//! xrebalance: move funds between a node's own channels via
//! independent circular self-payments, using askrene for route
//! computation on unmodified Core Lightning.
//!
//! This is the executor half of rebalancing, in the spirit of xpay:
//! callers say which channels to drain, which to fill, how much, and
//! at what price; xrebalance handles the how.  Strategy -- choosing
//! channels, timing, budgets -- belongs to higher-level tools.

mod coalesce;
mod exec;
mod onion_error;
mod overrides;
mod plan;
mod repeat;
mod spec;

use anyhow::anyhow;
use cln_plugin::options::{self, DefaultIntegerConfigOption};
use cln_plugin::{messages, Builder, Error, Plugin};
use serde::Deserialize;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// Learned constraints in the persistent xrebalance layer expire
/// after this many seconds.  Applied lazily before each request (and
/// once at init) -- askrene-age is a pure in-memory trim, so
/// per-request aging is effectively free and needs no timer.
/// Liquidity knowledge decays in hours as network traffic moves
/// balances; operators on slow networks (e.g. signet) should widen
/// this to keep accumulated knowledge longer.
///
/// All the options are dynamic (setconfig): restarting the plugin
/// to tune a knob would discard the very state being tuned -- the
/// claim table (stranding in-flight parts), the learned overrides,
/// and the coalescer cache.
///
/// Constraint knowledge should expire on the timescale of its
/// re-acquisition cost, and tenacious rounds cut re-testing a
/// corridor to one failed part.  Stale pessimism (a max bound on a
/// corridor that has since refilled) silently prunes routes until
/// it expires; stale optimism is rewritten by the first failure.
/// So age toward re-learning, but give knowledge time to be used:
/// 6 hours spans several runs of a periodic driver, so each run
/// inherits the runs before instead of restarting the map — in the
/// field, 3 hours expired corridors faster than routine traffic
/// re-probed them.
const OPT_CONSTRAINT_AGE: DefaultIntegerConfigOption = DefaultIntegerConfigOption {
    name: "xrebalance-constraint-age",
    default: 6 * 60 * 60,
    description: "seconds until learned constraints in the xrebalance layer expire",
    deprecated: false,
    dynamic: true,
    multi: false,
};

/// Learned gossip overrides (policy refreshes from onion failures,
/// node disables, channel exclusions) expire after this many
/// seconds.  A separate knob from the constraint age: overrides
/// assert what a peer enforces rather than where liquidity sits,
/// and the two decay on different clocks.
const OPT_OVERRIDE_AGE: DefaultIntegerConfigOption = DefaultIntegerConfigOption {
    name: "xrebalance-override-age",
    default: 60 * 60,
    description: "seconds until learned policy, node-disable, and \
                      channel-exclusion overrides expire",
    deprecated: false,
    dynamic: true,
    multi: false,
};

/// Snapshot window: how long the RPC waits so fast outcomes appear
/// directly in the response.  The response is only a snapshot -- the
/// authoritative result channel is the xrebalance_part notification,
/// emitted for EVERY part's terminal state, before or after the RPC
/// returns (a background watcher follows stragglers).  The wait
/// recurs every round, so the default is short; stragglers detach
/// with their amounts still counted as committed.
const OPT_PART_WAIT: DefaultIntegerConfigOption = DefaultIntegerConfigOption {
    name: "xrebalance-part-wait",
    default: 30,
    description: "default seconds the response waits for parts (per-request \
                  part_wait overrides; results always stream via the \
                  xrebalance_part notification)",
    deprecated: false,
    dynamic: true,
    multi: false,
};

/// Minimum msat a planned part must deliver.  Applied as the
/// htlc_minimum_msat of every destination mirror (plan.rs), so the
/// solver itself never plans a part below it: askrene's refine
/// stage drops sub-minimum flows and re-solves the remainder over
/// other corridors.  Fragments -- fee-free quantization slivers
/// riding truncated fee arithmetic -- carry no rebalance value at
/// any price; this floor keeps them out of the plan entirely.
/// 0 disables the floor.
const OPT_MIN_PART: DefaultIntegerConfigOption = DefaultIntegerConfigOption {
    name: "xrebalance-min-part-msat",
    default: 1_000_000,
    description: "minimum msat a planned part must deliver (fragment \
                  floor; 0 disables)",
    deprecated: false,
    dynamic: true,
    multi: false,
};

/// Least success estimate a planned part may have, in percent.
/// askrene reports a probability_ppm per route: the product over the
/// hops of a linear estimate between each channel's known minimum
/// and maximum liquidity (our own hops score 1.0).  A part below the
/// floor is dropped after the solve and not sent; when every part is
/// dropped the round sends nothing, as when no route is found.  The
/// check reads one number off each plan and keeps no state.  The
/// unit is percent, not ppm, so the value does not read as a fee
/// rate; whole percents are resolution enough for this estimate.
/// 0 disables the floor: no estimate is below it.
const OPT_MIN_PROBABILITY: DefaultIntegerConfigOption = DefaultIntegerConfigOption {
    name: "xrebalance-min-probability-percent",
    default: 0,
    description: "least success estimate, in percent, a planned part \
                  may have (per-request min_probability_percent overrides; \
                  0 disables)",
    deprecated: false,
    dynamic: true,
    multi: false,
};

/// How many plan-execute rounds one request may run (the
/// per-request maxrounds overrides).  Each round replans the
/// still-unmoved remainder against everything the earlier rounds'
/// failures taught (constraints, exclusions, policy refreshes), the
/// xpay ethos: keep trying until the amount moves or the request
/// can prove it cannot.  A round that delivers nothing and learns
/// nothing ends the loop early (the stall check), so the cap is a
/// backstop for feedback bugs, not the usual exit, and the default
/// is sized for that backstop role.  maxrounds=1 requests the old
/// single-shot behavior, response shape included.
const OPT_MAX_ROUNDS: DefaultIntegerConfigOption = DefaultIntegerConfigOption {
    name: "xrebalance-max-rounds",
    default: 50,
    description: "plan-execute rounds one request may run (per-request \
                      maxrounds overrides)",
    deprecated: false,
    dynamic: true,
    multi: false,
};

/// How long a request that ended with nothing more to explore
/// (more_to_explore_now = false) is remembered.  The same request
/// sent again within this time is answered at once and not planned
/// (repeat.rs).  The time is fixed and short: how often a request is
/// worth retrying beyond it is the caller's decision.  0 disables
/// the skip.
const OPT_REPEAT_WAIT: DefaultIntegerConfigOption = DefaultIntegerConfigOption {
    name: "xrebalance-repeat-wait",
    default: 30 * 60,
    description: "seconds the same request is not planned again after it                   reported nothing more to explore (per-request repeat_wait                   overrides; 0 disables)",
    deprecated: false,
    dynamic: true,
    multi: false,
};

/// Final-hop CLTV delta granted to each part's return leg.  The
/// htlc_accepted hook claims the HTLC the moment it arrives, but the
/// removal handshake still needs the peer to respond, and lightningd
/// force-closes a channel whose fulfilled incoming HTLC is still
/// present within ~cltv-delta/2 blocks of expiry (17 at the default
/// cltv-delta of 34).  This delta minus that buffer is how many
/// blocks a slow or flapping peer has to finish the removal before
/// the deadline check fires; a value at or below the buffer makes
/// every return leg a force-close race against the next block.
const OPT_FINAL_CLTV: DefaultIntegerConfigOption = DefaultIntegerConfigOption {
    name: "xrebalance-final-cltv",
    default: 40,
    description: "final-hop cltv delta for return legs (slack for \
                      the removal handshake before lightningd's \
                      fulfilled-HTLC close deadline)",
    deprecated: false,
    dynamic: true,
    multi: false,
};

/// Notification topic: one event per part reaching a terminal state,
/// carrying the part's own payment_hash (parts are independent
/// payments, not an MPP set), part_index, first-hop scid, real
/// return-hop scid, delivered_msat, fee_msat, and status, plus the
/// caller's label -- the request-level correlator.
pub const TOPIC_PART: &str = "xrebalance_part";

/// A registered self-payment part we will claim on arrival.  One
/// entry serves exactly one HTLC (parts are independent payments
/// with their own hashes), so the entry is CONSUMED when claimed,
/// and dropped when its part terminally fails.  The 24h prune in
/// exec.rs is the backstop for parts whose watcher was lost.
pub struct Claim {
    pub preimage: String,
    pub payment_secret: String,
    /// Msat the part's final hop delivers (the route's last
    /// amount_out); an HTLC offering less does not settle.  See
    /// try_claim.
    pub amount_msat: u64,
    pub created: u64,
}

#[derive(Clone)]
pub struct State {
    /// Path to the lightningd RPC socket (plugins start with CWD =
    /// lightning-dir, so the relative rpc_file works as-is).
    pub rpc_path: PathBuf,
    /// Seconds until learned constraints expire (dynamic; read per
    /// request).
    pub constraint_age: Arc<AtomicU64>,
    /// Bound on the synchronous part wait (dynamic; read per
    /// request).
    pub part_wait_secs: Arc<AtomicU64>,
    /// Fragment floor: least msat a planned part may deliver
    /// (dynamic; read per request).
    pub min_part_msat: Arc<AtomicU64>,
    /// Probability floor: least success estimate, in percent, a
    /// planned part may have; 0 disables (dynamic; read per request).
    pub min_probability_percent: Arc<AtomicU64>,
    /// Round cap for the tenacious loop (dynamic; read per
    /// request).
    pub max_rounds: Arc<AtomicU64>,
    /// Seconds a request that ended with nothing more to explore is
    /// remembered (dynamic; read per request); 0 disables the skip.
    pub repeat_wait_secs: Arc<AtomicU64>,
    /// The remembered requests (repeat.rs).
    pub repeats: Arc<Mutex<repeat::Repeats>>,
    /// Final-hop cltv delta for return legs (dynamic; read per
    /// request).
    pub final_cltv: Arc<AtomicU64>,
    /// One request at a time: concurrent requests would race each
    /// other for the same liquidity and re-learn the same failures,
    /// so non-dryrun requests queue here.
    pub request_gate: Arc<tokio::sync::Mutex<()>>,
    /// Counts every feedback write (informs, exclusions, policy
    /// stores, node disables).  A round that moves nothing and
    /// leaves this unchanged would replan identically: the loop
    /// stops instead (the stall check).  The response's
    /// more_to_explore_now reads it the same way.
    pub feedback_writes: Arc<AtomicU64>,
    /// payment_hash (hex) -> claim, consulted by htlc_accepted.
    pub claims: Arc<Mutex<HashMap<String, Claim>>>,
    /// Fewest blocks to its expiry at which an arriving part is
    /// claimed: lightningd's cltv-final, its own minimum for a
    /// final-hop HTLC.  Read by the first plan, so it is set before
    /// any claim exists.
    pub min_claim_blocks: Arc<OnceLock<i64>>,
    /// Terminal outcomes of parts that detached to background_watch,
    /// keyed by payment_hash; the owning request reconciles them into
    /// its pending/committed accounting.
    pub detached_outcomes: Arc<Mutex<HashMap<String, exec::DetachedOutcomeRecord>>>,
    /// Suppresses redundant persistent-layer informs (coalesce.rs).
    pub coalescer: Arc<Mutex<coalesce::Coalescer>>,
    /// Learned gossip overrides, applied per request (overrides.rs).
    pub overrides: Arc<Mutex<overrides::Overrides>>,
    /// Our node id, filled by the first plan; feedback needs it to
    /// refuse disabling our own node.
    pub self_id: Arc<OnceLock<String>>,
    /// Whether the node has askrene-constrain-channel, filled by the
    /// first liquidity write (plan.rs).
    pub constrain_channel: Arc<OnceLock<bool>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct XRebalanceParams {
    /// Channels to drain (our outgoing scids), each with an optional
    /// cap on how much this request draws from it (spec.rs).
    sources: Vec<spec::ChanSpec>,
    /// Channels to fill (our incoming scids), each with an optional
    /// cap on how much this request delivers into it.
    destinations: Vec<spec::ChanSpec>,
    /// Ceiling on the amount to move; partial delivery is the norm,
    /// zero delivered is a result rather than an error.  Clamped to
    /// what the channels can carry under their caps (plan.rs).
    amount_msat: u64,
    /// Strict whole-request fee budget: exactly one of these.
    #[serde(default)]
    maxfee_ppm: Option<u64>,
    #[serde(default)]
    maxfee_msat: Option<u64>,
    /// Caller correlation id, echoed in the response and in every
    /// xrebalance_part notification, and prefixed to this request's
    /// log lines.  Defaults to a random 8-hex-char id so concurrent
    /// requests never share a log prefix.
    #[serde(default)]
    label: Option<String>,
    /// Plan only: compute and return routes, execute nothing.
    #[serde(default)]
    dryrun: Option<bool>,
    #[serde(default)]
    maxparts: Option<u32>,
    /// Plan-execute rounds this request may run; each round replans
    /// the remainder with everything earlier failures taught.
    /// Defaults to the xrebalance-max-rounds option.
    #[serde(default)]
    maxrounds: Option<u32>,
    /// Probability-floor override: parts whose success estimate is
    /// below this percentage are not sent; 0 sends every part.
    /// Defaults to the xrebalance-min-probability-percent option.
    #[serde(default)]
    min_probability_percent: Option<u64>,
    /// Snapshot-window override: seconds the response waits for
    /// parts, 0 to return immediately.  Defaults to the
    /// xrebalance-part-wait option.  Results stream via the
    /// xrebalance_part notification either way.
    #[serde(default)]
    part_wait: Option<u64>,
    /// Include the per-round detail (each round with its parts) in
    /// the multi-round response.  Off by default: the response then
    /// carries the request totals and the summary block, and
    /// per-part detail remains available on the xrebalance_part
    /// notification stream.  maxrounds=1's single-shot response is
    /// unchanged either way.
    #[serde(default)]
    verbose: Option<bool>,
    /// Repeat-wait override: seconds within which this request is
    /// not planned again when the same request ended with nothing
    /// more to explore; 0 plans it now.  Defaults to the
    /// xrebalance-repeat-wait option.
    #[serde(default)]
    repeat_wait: Option<u64>,
}

/// Group digits with '_' for log readability: 10005958 -> 10_005_958.
/// Log lines only; JSON values stay plain numbers.
pub fn eng(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            out.push('_');
        }
        out.push(c);
    }
    out
}

/// Render a parts-per-million value as a percentage with one
/// decimal for log lines: 900_000 -> "90.0".  JSON keeps the ppm.
pub fn percent(ppm: u64) -> String {
    format!("{:.1}", ppm as f64 / 10_000.0)
}

fn main() -> Result<(), Error> {
    // The framework's logger drops records below CLN_PLUGIN_LOG
    // (default info) inside the process, so our per-request detail
    // never reaches lightningd.  Default our crate to debug: one
    // summary line per part.  The per-hop chatter sits at trace,
    // off by default; set CLN_PLUGIN_LOG=info,xrebalance=trace in
    // lightningd's environment (plugins inherit it) to get it.
    // Must happen before the runtime spawns threads.
    if std::env::var_os("CLN_PLUGIN_LOG").is_none() {
        std::env::set_var("CLN_PLUGIN_LOG", "info,xrebalance=debug");
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Error> {
    let Some(configured) = Builder::new(tokio::io::stdin(), tokio::io::stdout())
        .option(OPT_CONSTRAINT_AGE)
        .option(OPT_OVERRIDE_AGE)
        .option(OPT_PART_WAIT)
        .option(OPT_MIN_PART)
        .option(OPT_MIN_PROBABILITY)
        .option(OPT_MAX_ROUNDS)
        .option(OPT_REPEAT_WAIT)
        .option(OPT_FINAL_CLTV)
        .notification(messages::NotificationTopic::new(TOPIC_PART))
        .rpcmethod(
            "xrebalance",
            "Move up to amount_msat from source channels to destination \
             channels via independent circular self-payments",
            xrebalance,
        )
        .rpcmethod(
            "xrebalance-stats",
            "Report plugin state: persistent-layer contents, learned \
             overrides, claim table, coalescer cache",
            xrebalance_stats,
        )
        .setconfig_callback(setconfig)
        .hook("htlc_accepted", htlc_accepted)
        .dynamic()
        .configure()
        .await?
    else {
        return Ok(());
    };
    let constraint_age = u64::try_from(configured.option(&OPT_CONSTRAINT_AGE)?)
        .map_err(|_| anyhow!("xrebalance-constraint-age must be positive"))?;
    let override_age = u64::try_from(configured.option(&OPT_OVERRIDE_AGE)?)
        .map_err(|_| anyhow!("xrebalance-override-age must be positive"))?;
    let part_wait = u64::try_from(configured.option(&OPT_PART_WAIT)?)
        .map_err(|_| anyhow!("xrebalance-part-wait must be positive"))?;
    let min_part = u64::try_from(configured.option(&OPT_MIN_PART)?)
        .map_err(|_| anyhow!("xrebalance-min-part-msat must not be negative"))?;
    let min_probability = u64::try_from(configured.option(&OPT_MIN_PROBABILITY)?)
        .ok()
        .filter(|&p| p <= 100)
        .ok_or_else(|| anyhow!("xrebalance-min-probability-percent must be 0 to 100"))?;
    let max_rounds = u64::try_from(configured.option(&OPT_MAX_ROUNDS)?)
        .ok()
        .filter(|&r| r >= 1)
        .ok_or_else(|| anyhow!("xrebalance-max-rounds must be at least 1"))?;
    let repeat_wait = u64::try_from(configured.option(&OPT_REPEAT_WAIT)?)
        .map_err(|_| anyhow!("xrebalance-repeat-wait must not be negative"))?;
    let final_cltv = u64::try_from(configured.option(&OPT_FINAL_CLTV)?)
        .ok()
        .filter(|&c| c >= 1)
        .ok_or_else(|| anyhow!("xrebalance-final-cltv must be at least 1"))?;
    let state = State {
        rpc_path: PathBuf::from(configured.configuration().rpc_file.as_str()),
        constraint_age: Arc::new(AtomicU64::new(constraint_age)),
        part_wait_secs: Arc::new(AtomicU64::new(part_wait)),
        min_part_msat: Arc::new(AtomicU64::new(min_part)),
        min_probability_percent: Arc::new(AtomicU64::new(min_probability)),
        max_rounds: Arc::new(AtomicU64::new(max_rounds)),
        repeat_wait_secs: Arc::new(AtomicU64::new(repeat_wait)),
        repeats: Arc::new(Mutex::new(repeat::Repeats::default())),
        final_cltv: Arc::new(AtomicU64::new(final_cltv)),
        request_gate: Arc::new(tokio::sync::Mutex::new(())),
        feedback_writes: Arc::new(AtomicU64::new(0)),
        claims: Arc::new(Mutex::new(HashMap::new())),
        min_claim_blocks: Arc::new(OnceLock::new()),
        detached_outcomes: Arc::new(Mutex::new(HashMap::new())),
        coalescer: Arc::new(Mutex::new(coalesce::Coalescer::new(constraint_age))),
        overrides: Arc::new(Mutex::new(overrides::Overrides::new(override_age))),
        self_id: Arc::new(OnceLock::new()),
        constrain_channel: Arc::new(OnceLock::new()),
    };
    let plugin = configured.start(state).await?;
    log::info!(
        "xrebalance v{} started: constraint-age {}s, override-age {}s, \
         part-wait {}s, min-part {}msat, min-probability {}%, \
         max-rounds {}, repeat-wait {}s, final-cltv {}",
        env!("CARGO_PKG_VERSION"),
        eng(constraint_age),
        eng(override_age),
        eng(part_wait),
        eng(min_part),
        eng(min_probability),
        eng(max_rounds),
        eng(repeat_wait),
        final_cltv,
    );
    tokio::spawn(log_stats_hourly(plugin.state().clone()));
    plugin.join().await
}

/// Draw each capped spec down by the flow earlier rounds committed
/// through its channel: a per-target limit is one pot across the
/// rounds, like an absolute fee budget.  Uncapped specs stay
/// uncapped.
fn draw_down(specs: &mut [spec::ChanSpec], committed: &HashMap<String, u64>) {
    for s in specs {
        if let (Some(cap), Some(used)) = (s.max_msat, committed.get(&s.scid)) {
            s.max_msat = Some(cap.saturating_sub(*used));
        }
    }
}

/// The request's running totals: what the rounds delivered, what the
/// detached parts still hold in flight, and the per-target
/// commitments the later rounds draw down from.
#[derive(Default)]
struct RequestTotals {
    delivered_msat: u64,
    fee_msat: u64,
    /// Planned amounts of parts still in flight; the loop treats
    /// them as committed.
    pending_msat: u64,
    /// Planned fees of those parts, reserved against an absolute
    /// (msat) budget.
    pending_fee_msat: u64,
    /// Detached parts whose terminal outcome has been folded, by
    /// class.
    parts_failed: u64,
    parts_complete: u64,
    /// Committed flow by target channel so far -- sent (sources,
    /// fees included) and delivered (destinations) -- drawn down
    /// from the per-target limits each round, so a limit bounds the
    /// whole request, not each round.
    source_committed: HashMap<String, u64>,
    dest_committed: HashMap<String, u64>,
    /// The paths this request has failed for liquidity, each with
    /// the amount that failed, so a later plan that only retries
    /// them is not sent (see retries_liquidity_failures).
    liquidity_failed: HashMap<Vec<String>, u64>,
}

impl RequestTotals {
    fn add_round(&mut self, o: &exec::ExecOutcome) {
        self.delivered_msat += o.delivered_msat;
        self.fee_msat += o.fee_msat;
        self.pending_msat += o.pending_msat;
        self.pending_fee_msat += o.pending_fee_msat;
        for (scid, msat) in &o.source_committed_msat {
            *self.source_committed.entry(scid.clone()).or_default() += *msat;
        }
        for (scid, msat) in &o.dest_committed_msat {
            *self.dest_committed.entry(scid.clone()).or_default() += *msat;
        }
        for (path, amt) in &o.liquidity_failed {
            self.liquidity_failed.insert(path.clone(), *amt);
        }
    }

    /// Fold one terminal detached-part record into the totals.
    /// Only a failure gives the reservation back: a part that
    /// completed has permanently consumed its share of the
    /// per-channel caps for this request -- the cap bounds the whole
    /// request, not each round, so releasing a success would let
    /// draw_down re-grant that allowance to a later round and push a
    /// channel past its max_msat.
    fn fold(&mut self, rec: &exec::DetachedOutcomeRecord) {
        self.pending_msat = self.pending_msat.saturating_sub(rec.planned_msat);
        self.pending_fee_msat = self
            .pending_fee_msat
            .saturating_sub(rec.planned_sent_msat.saturating_sub(rec.planned_msat));
        if rec.failed {
            let src = self
                .source_committed
                .entry(rec.source_scid.clone())
                .or_default();
            *src = src.saturating_sub(rec.planned_sent_msat);
            let dst = self
                .dest_committed
                .entry(rec.dest_scid.clone())
                .or_default();
            *dst = dst.saturating_sub(rec.planned_msat);
            self.parts_failed += 1;
            // A liquidity failure enters the retry-stop ledger with
            // the amount it gives back.  Without the entry a later
            // plan could repeat the failed route a little lower,
            // round after round up to maxrounds, with the request
            // gate held (retries_liquidity_failures).
            if let Some(path) = &rec.liquidity_failed_path {
                self.liquidity_failed.insert(path.clone(), rec.planned_msat);
            }
        } else {
            self.delivered_msat += rec.planned_msat;
            self.fee_msat += rec.planned_sent_msat.saturating_sub(rec.planned_msat);
            self.parts_complete += 1;
        }
    }

    /// Fold the terminal outcomes of this request's detached parts
    /// into the totals; called at the top of each round and once
    /// more before the response is rendered, so the pending fields
    /// report only what is still in flight.  A liquidity-class
    /// failure also enters the retry-stop ledger with the
    /// reservation it refunds.  Returns whether any outcome was
    /// folded.
    fn reconcile(&mut self, state: &State, known: &mut HashSet<String>, req: &str) -> bool {
        let mut records = state
            .detached_outcomes
            .lock()
            .expect("detached outcomes lock");
        let done: Vec<String> = known
            .iter()
            .filter(|h| records.contains_key(*h))
            .cloned()
            .collect();
        let folded = !done.is_empty();
        for hash in done {
            let rec = records.remove(&hash).expect("checked present");
            known.remove(&hash);
            self.fold(&rec);
            log::debug!(
                "req {req}: detached part {hash} reached terminal state: \
                 pending now {} msat",
                eng(self.pending_msat)
            );
        }
        folded
    }

    /// Settled plus in-flight: what the request has committed so far.
    fn committed_msat(&self) -> u64 {
        self.delivered_msat.saturating_add(self.pending_msat)
    }
}

/// How a multi-round request ended, as far as the same request sent
/// again is concerned.
struct RequestEnd {
    delivered_msat: u64,
    /// Still in flight when the response is built.
    pending_msat: u64,
    /// A feedback write landed after the last plan started.
    learned_since_plan: bool,
    /// A detached part's outcome was folded into the totals after
    /// the last plan started: a failure gave its reservation back.
    folded_since_plan: bool,
    /// A later round's planning or execution error ended the loop.
    ended_by_error: bool,
}

impl RequestEnd {
    /// Whether the same request, sent again right away, could end
    /// differently.  False only when the request ended where the
    /// next one would start: nothing delivered and nothing in flight,
    /// so the balances are unchanged, and nothing new since its last
    /// plan, so the next plan would be that one again.  The last plan
    /// decides, not the whole request: one that learned in an early
    /// round and then found no route, or only retries of routes it
    /// had failed, has already planned with what it learned.  False
    /// holds only for now -- a balance that moves or a learned fact
    /// that expires changes the next plan.
    fn more_to_explore_now(&self) -> bool {
        self.delivered_msat > 0
            || self.pending_msat > 0
            || self.learned_since_plan
            || self.folded_since_plan
            || self.ended_by_error
    }
}

async fn xrebalance(
    _plugin: Plugin<State>,
    params: serde_json::Value,
) -> Result<serde_json::Value, Error> {
    let started = std::time::Instant::now();
    let mut parsed: XRebalanceParams = serde_json::from_value(params)
        .map_err(|e| anyhow!("invalid parameters: {e} (pass parameters by keyword)"))?;
    if parsed.label.is_none() {
        parsed.label = Some(format!("{:08x}", rand::random::<u32>()));
    }

    if parsed.maxfee_ppm.is_none() == parsed.maxfee_msat.is_none() {
        return Err(anyhow!(
            "exactly one of maxfee_ppm or maxfee_msat is required"
        ));
    }
    if parsed.sources.is_empty() || parsed.destinations.is_empty() {
        return Err(anyhow!(
            "sources and destinations must each name at least one channel"
        ));
    }
    if let Some(scid) = spec::find_duplicate(&parsed.sources) {
        return Err(anyhow!("duplicate source {scid}"));
    }
    if let Some(scid) = spec::find_duplicate(&parsed.destinations) {
        return Err(anyhow!("duplicate destination {scid}"));
    }
    if parsed.maxparts == Some(0) {
        return Err(anyhow!("maxparts must be at least 1"));
    }
    if parsed.maxrounds == Some(0) {
        return Err(anyhow!("maxrounds must be at least 1"));
    }
    if parsed.min_probability_percent.is_some_and(|p| p > 100) {
        return Err(anyhow!("min_probability_percent must be at most 100"));
    }
    if parsed.amount_msat == 0 {
        return Err(anyhow!("amount_msat must be positive"));
    }

    // Log the budget in both forms, whichever one was given
    // (amount_msat is validated positive above).
    let budget_msat = parsed.maxfee_msat.unwrap_or_else(|| {
        u64::try_from(
            u128::from(parsed.amount_msat) * u128::from(parsed.maxfee_ppm.unwrap_or(0)) / 1_000_000,
        )
        .unwrap_or(u64::MAX)
    });
    let budget_ppm = u128::from(budget_msat) * 1_000_000 / u128::from(parsed.amount_msat);
    log::debug!(
        "req {}: move up to {}msat, {} sources -> {} destinations, \
         budget {}msat ({}ppm){}",
        parsed.label.as_deref().unwrap_or("?"),
        eng(parsed.amount_msat),
        parsed.sources.len(),
        parsed.destinations.len(),
        eng(budget_msat),
        eng(u64::try_from(budget_ppm).unwrap_or(u64::MAX)),
        if parsed.dryrun.unwrap_or(false) {
            " (dryrun)"
        } else {
            ""
        },
    );
    let state = _plugin.state();
    if parsed.dryrun.unwrap_or(false) {
        let planned = plan::plan(state, &parsed).await?;
        if planned.routes.is_empty() {
            log::debug!(
                "req {}: no parts: {}",
                parsed.label.as_deref().unwrap_or("?"),
                planned
                    .detail
                    .as_deref()
                    .unwrap_or("planner returned no routes"),
            );
        }
        return Ok(plan::dryrun_response(&parsed, &planned));
    }

    // The tenacious loop: replan the still-unmoved remainder each
    // round, against everything the earlier rounds' failures taught.
    // With maxrounds 1 this is exactly the old single-shot
    // request, response shape included.
    let rounds_max = parsed
        .maxrounds
        .map(u64::from)
        .unwrap_or_else(|| state.max_rounds.load(Ordering::Relaxed))
        .max(1);
    // One request at a time (see State.request_gate); the RPC
    // blocking through the rounds is what paces a sequential driver.
    let _gate = state.request_gate.lock().await;
    let req = parsed.label.clone().unwrap_or_else(|| "?".into());
    // The same request, sent again while its last answer still
    // stands, is not planned again (repeat.rs).  Only the multi-round
    // response carries more_to_explore_now, so a single-shot request
    // is neither remembered nor skipped.
    let repeat_key = (rounds_max > 1).then(|| {
        repeat::RequestKey::new(
            &parsed.sources,
            &parsed.destinations,
            parsed.amount_msat,
            parsed.maxfee_ppm,
            parsed.maxfee_msat,
            parsed.maxparts,
            parsed.min_probability_percent,
        )
    });
    // The balances the request starts from: a remembered answer is
    // checked against them, and this request is remembered with
    // them.  If they cannot be read the request is neither.
    let start_balances = match &repeat_key {
        Some(_) => plan::channel_balances(state, &parsed.sources, &parsed.destinations)
            .await
            .ok(),
        None => None,
    };
    if let (Some(key), Some(balances)) = (&repeat_key, &start_balances) {
        // No answer stands past the constraint age: by then what the
        // plugin had recorded has expired, and the next plan differs.
        let wait = parsed
            .repeat_wait
            .unwrap_or_else(|| state.repeat_wait_secs.load(Ordering::Relaxed))
            .min(state.constraint_age.load(Ordering::Relaxed));
        let standing = state.repeats.lock().expect("repeats lock").standing_age(
            key,
            plan::now_secs(),
            wait,
            balances,
        );
        if let Some(age) = standing {
            let stop_reason = format!(
                "skipped: the same request reported nothing more to explore {} ago",
                short_duration(age)
            );
            log::debug!("req {req}: finished after 0 round(s): {stop_reason}");
            return Ok(request_response(
                &parsed,
                "skipped",
                &stop_reason,
                false,
                &RequestTotals::default(),
                Vec::new(),
                0,
            ));
        }
    }
    let mut rounds: Vec<serde_json::Value> = Vec::new();
    let mut totals = RequestTotals::default();
    let fragment_msat = state.min_part_msat.load(Ordering::Relaxed).max(1);
    let mut round: u64 = 0;
    let stop_reason: String;
    // The detached parts this request is still waiting on: their
    // watchers write terminal outcomes to the shared record, and
    // each round reconciles them so a failure releases its
    // reservation instead of sitting as pending to the end of the
    // request.
    let mut detached_known: HashSet<String> = HashSet::new();
    // For more_to_explore_now: the feedback count when the latest
    // plan started, whether a detached part was folded since, and
    // whether an error ended the loop.  The count is shared with the
    // watchers of earlier requests' late parts; a write of theirs
    // changes what the next plan sees just the same.
    let mut fb_at_plan = state.feedback_writes.load(Ordering::Relaxed);
    let mut folded_since_plan = false;
    let mut ended_by_error = false;

    loop {
        round += 1;
        folded_since_plan |= totals.reconcile(state, &mut detached_known, &req);
        // Amounts still in flight count as committed: if a straggler
        // later fails, this request under-delivers rather than
        // double-spending its liquidity on a retry.
        let remaining = parsed.amount_msat.saturating_sub(totals.committed_msat());
        if round > 1 && remaining < fragment_msat {
            stop_reason = if remaining == 0 {
                "amount fully committed".into()
            } else {
                format!("remaining {}msat below the fragment floor", eng(remaining))
            };
            break;
        }
        let mut round_params = parsed.clone();
        round_params.amount_msat = remaining;
        if let Some(pot) = parsed.maxfee_msat {
            // An absolute budget is one pot across the rounds:
            // settled and reserved (pending-part) fees come off it.
            round_params.maxfee_msat =
                Some(pot.saturating_sub(totals.fee_msat.saturating_add(totals.pending_fee_msat)));
        }
        // Per-target limits are one pot across the rounds too.
        draw_down(&mut round_params.sources, &totals.source_committed);
        draw_down(&mut round_params.destinations, &totals.dest_committed);
        fb_at_plan = state.feedback_writes.load(Ordering::Relaxed);
        folded_since_plan = false;
        let planned = match plan::plan(state, &round_params).await {
            Ok(p) => p,
            // A later round must not turn work already done into an
            // RPC error; report what happened instead.
            Err(e) if round > 1 => {
                stop_reason = format!("round {round} planning failed: {e}");
                ended_by_error = true;
                break;
            }
            Err(e) => return Err(e),
        };
        let no_routes = planned.routes.is_empty();
        if no_routes {
            log::debug!(
                "req {req}: no parts: {}",
                planned
                    .detail
                    .as_deref()
                    .unwrap_or("planner returned no routes"),
            );
        }
        // A liquidity failure at X is stored as "at most X - 1", so
        // the next solve may plan the same path a little lower (one
        // msat, or one flow unit), round after round; each failure
        // is a feedback write, so the stall check below never sees
        // it.  A plan that only retries failed paths within the
        // tolerance of their amounts ends the request unsent.
        let retry_tolerance_msat =
            plan::retry_tolerance_msat(fragment_msat, planned.effective_amount_msat);
        if round > 1
            && plan::retries_liquidity_failures(
                &planned.routes,
                &totals.liquidity_failed,
                retry_tolerance_msat,
            )
        {
            stop_reason = format!(
                "stalled: every planned part retries a route this request \
                 already failed for liquidity, within {} msat of the amount",
                eng(retry_tolerance_msat)
            );
            break;
        }
        let outcome = match exec::execute(&_plugin, &round_params, &planned, started).await {
            Ok(o) => o,
            Err(e) if round > 1 => {
                stop_reason = format!("round {round} execution failed: {e}");
                ended_by_error = true;
                break;
            }
            Err(e) => return Err(e),
        };
        for hash in &outcome.detached {
            detached_known.insert(hash.clone());
        }
        let round_delivered = outcome.delivered_msat;
        totals.add_round(&outcome);
        rounds.push(outcome.response);
        if rounds_max > 1 {
            log::debug!(
                "req {req}: round {round}/{rounds_max}: delivered {} msat \
                 this round ({} total), {} msat pending, {} msat remaining",
                eng(round_delivered),
                eng(totals.delivered_msat),
                eng(totals.pending_msat),
                eng(parsed.amount_msat.saturating_sub(totals.committed_msat())),
            );
        }
        if no_routes {
            stop_reason = format!(
                "no further routes: {}",
                planned.detail.as_deref().unwrap_or("planner returned none")
            );
            break;
        }
        if round >= rounds_max {
            stop_reason = "round limit".into();
            break;
        }
        if outcome.delivered_msat == 0
            && outcome.pending_msat == 0
            && state.feedback_writes.load(Ordering::Relaxed) == fb_at_plan
        {
            // Nothing moved and nothing was learned: the next solve
            // would be identical.
            stop_reason = "stalled: a round moved nothing and learned \
                           nothing"
                .into();
            break;
        }
    }
    if rounds_max == 1 {
        // Single-shot compatibility: the old response, exactly.
        return Ok(rounds.pop().expect("round 1 always executes"));
    }
    // rounds.len(), not the loop counter: the counter has already
    // advanced for the round a top-of-loop exit never ran.
    log::debug!(
        "req {req}: finished after {} round(s): {stop_reason}",
        rounds.len()
    );
    // Once more, so a failure that landed after the last round is
    // not reported as pending in the response.
    folded_since_plan |= totals.reconcile(state, &mut detached_known, &req);
    // A watcher writes its part's feedback before the record folded
    // above, so a part no longer pending has its write counted here.
    let end = RequestEnd {
        delivered_msat: totals.delivered_msat,
        pending_msat: totals.pending_msat,
        learned_since_plan: state.feedback_writes.load(Ordering::Relaxed) != fb_at_plan,
        folded_since_plan,
        ended_by_error,
    };
    let more_to_explore_now = end.more_to_explore_now();
    if let (Some(key), Some(balances)) = (repeat_key, start_balances) {
        let mut repeats = state.repeats.lock().expect("repeats lock");
        if more_to_explore_now {
            repeats.forget(&key);
        } else {
            repeats.remember(
                key,
                plan::now_secs(),
                balances,
                state.constraint_age.load(Ordering::Relaxed),
            );
        }
    }
    // The parts still pending at response time are exactly this
    // request's detached parts without a terminal outcome yet.
    Ok(request_response(
        &parsed,
        "executed",
        &stop_reason,
        more_to_explore_now,
        &totals,
        rounds,
        detached_known.len() as u64,
    ))
}

/// The multi-round response: the request totals, then the summary.
/// A skipped request renders through here as well, so both answers
/// carry the same fields.
fn request_response(
    parsed: &XRebalanceParams,
    status: &str,
    stop_reason: &str,
    more_to_explore_now: bool,
    totals: &RequestTotals,
    rounds: Vec<serde_json::Value>,
    parts_pending: u64,
) -> serde_json::Value {
    let summary = summarize_rounds(&rounds, totals, parts_pending);
    let mut response = serde_json::json!({
        "status": status,
        "label": parsed.label,
        "amount_msat": parsed.amount_msat,
        "rounds_run": rounds.len(),
        "stop_reason": stop_reason,
        "more_to_explore_now": more_to_explore_now,
        "delivered_msat": totals.delivered_msat,
        "fee_msat": totals.fee_msat,
        "fee_ppm": plan::fee_ppm(totals.fee_msat, totals.delivered_msat),
        "pending_msat": totals.pending_msat,
        "summary": summary,
    });
    if parsed.verbose.unwrap_or(false) {
        response["rounds"] = serde_json::Value::Array(rounds);
    }
    response
}

/// A duration for a log line or a stop reason: seconds under a
/// minute, whole minutes from there.
fn short_duration(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else {
        format!("{}m", secs / 60)
    }
}

/// Digest a multi-round request into the few numbers a caller scans
/// for first.  The field is named "summary" because the response
/// object's keys serialize in sorted order, which lands it after
/// the bulky "rounds" array: the summary is what remains on screen
/// when the details scroll by.
///
/// The status counts render from `totals`, the reconciled record --
/// a detached part that reached its terminal state after its round
/// closed counts at its outcome, not as the "pending" its saved
/// round still says -- and `closest_miss` is decided on those same
/// counts.
fn summarize_rounds(
    rounds: &[serde_json::Value],
    totals: &RequestTotals,
    parts_pending: u64,
) -> serde_json::Value {
    let parts: Vec<&serde_json::Value> = rounds
        .iter()
        .filter_map(|r| r["parts"].as_array())
        .flatten()
        .collect();
    let count = |s: &str| parts.iter().filter(|p| p["status"] == s).count() as u64;
    let complete = count("complete") + totals.parts_complete;
    let failed = count("failed") + totals.parts_failed;
    let mut summary = json!({
        "rounds": rounds.len(),
        "parts": parts.len(),
        "parts_complete": complete,
        "parts_failed": failed,
        "parts_pending": parts_pending,
        "delivered_msat": totals.delivered_msat,
        "fee_msat": totals.fee_msat,
        "fee_ppm": plan::fee_ppm(totals.fee_msat, totals.delivered_msat),
        "pending_msat": totals.pending_msat,
    });
    if complete == 0 && parts_pending == 0 {
        // Nothing moved and nothing is in flight: report the part
        // that came nearest to landing, so the wall is visible
        // without reading the rounds.  Nearest = fewest hops left
        // uncrossed; ties go to the largest amount.
        let closest = parts
            .iter()
            .filter(|p| p["status"] == "failed")
            .filter_map(|p| p["hops_short"].as_u64().map(|h| (h, p)))
            .min_by_key(|(h, p)| (*h, u64::MAX - p["planned_msat"].as_u64().unwrap_or(0)));
        if let Some((hops_short, part)) = closest {
            summary["closest_miss"] = json!({
                "hops_short": hops_short,
                "planned_msat": part["planned_msat"],
                "erring_scidd": part["erring_scidd"],
                "failcode": part["failcode"],
                "failcode_name": part["failcode"]
                    .as_u64()
                    .map(onion_error::failcode_name),
            });
        }
    }
    summary
}

/// Our persistent layer as askrene-listlayers reports it; None
/// until the first request creates it.
async fn persistent_layer(rpc_path: &Path) -> Result<Option<serde_json::Value>, Error> {
    let mut rpc = cln_rpc::ClnRpc::new(rpc_path)
        .await
        .map_err(|e| anyhow!("connecting to lightningd rpc: {e}"))?;
    // List every layer and pick ours by name: asking for a layer
    // that does not exist is an error, and ours does not exist until
    // the first request creates it.
    let mut listed = rpc
        .call_raw::<serde_json::Value, serde_json::Value>("askrene-listlayers", &json!({}))
        .await
        .map_err(|e| anyhow!("askrene-listlayers: {e}"))?;
    Ok(listed["layers"].as_array_mut().and_then(|layers| {
        layers
            .iter()
            .position(|l| l["layer"].as_str() == Some(plan::PERSISTENT_LAYER))
            .map(|i| layers.swap_remove(i))
    }))
}

fn constraints_of(layer: &serde_json::Value) -> &[serde_json::Value] {
    layer["constraints"].as_array().map_or(&[], Vec::as_slice)
}

/// Counts over the persistent layer's constraints, shared by the
/// stats command and the stats log line.
struct LayerCounts {
    constraints: usize,
    minimums: usize,
    /// Distinct directions with a max-bound (one askrene can
    /// short-circuit at plan time) and with a min-bound.
    dirs_with_max: usize,
    dirs_with_min: usize,
    /// Entries stacked per direction, ascending.  Its length is the
    /// number of distinct directions.
    depths: Vec<u64>,
    oldest: Option<u64>,
    newest: Option<u64>,
}

fn layer_counts(constraints: &[serde_json::Value]) -> LayerCounts {
    let mut depth: HashMap<&str, u64> = HashMap::new();
    let mut dirs_with_max: HashSet<&str> = HashSet::new();
    let mut dirs_with_min: HashSet<&str> = HashSet::new();
    for c in constraints {
        let Some(d) = c["short_channel_id_dir"].as_str() else {
            continue;
        };
        *depth.entry(d).or_insert(0) += 1;
        if c["maximum_msat"].is_u64() {
            dirs_with_max.insert(d);
        }
        if c["minimum_msat"].is_u64() {
            dirs_with_min.insert(d);
        }
    }
    let mut depths: Vec<u64> = depth.values().copied().collect();
    depths.sort_unstable();
    let timestamps = || constraints.iter().filter_map(|c| c["timestamp"].as_u64());
    LayerCounts {
        constraints: constraints.len(),
        minimums: constraints
            .iter()
            .filter(|c| c["minimum_msat"].is_u64())
            .count(),
        dirs_with_max: dirs_with_max.len(),
        dirs_with_min: dirs_with_min.len(),
        depths,
        oldest: timestamps().min(),
        newest: timestamps().max(),
    }
}

/// The stats log line: the layer and override counts, each under
/// the name xrebalance-stats reports it by.  The two ages are in
/// seconds before `now`.
fn stats_line(
    layer: Option<&LayerCounts>,
    now: u64,
    constraint_age: u64,
    (channel_updates, disabled_nodes, exclusions): (usize, usize, usize),
    feedback_writes: u64,
) -> String {
    let layer = match layer {
        None => "absent".to_owned(),
        Some(c) => {
            let ages = match (c.oldest, c.newest) {
                (Some(oldest), Some(newest)) => format!(
                    " oldest_constraint_age={} newest_constraint_age={}",
                    now.saturating_sub(oldest),
                    now.saturating_sub(newest),
                ),
                _ => String::new(),
            };
            format!(
                "constraints={} constraint_scidds={} dirs_with_max={} dirs_with_min={}{ages} \
                 constraint_age={constraint_age}",
                c.constraints,
                c.depths.len(),
                c.dirs_with_max,
                c.dirs_with_min,
            )
        }
    };
    format!(
        "stats: layer {layer}; overrides exclusions={exclusions} \
         channel_updates={channel_updates} disabled_nodes={disabled_nodes}; \
         feedback_writes={feedback_writes}"
    )
}

/// Seconds from `now` to the next full hour of the clock, 1 to 3600.
fn secs_until_next_hour(now: u64) -> u64 {
    3600 - now % 3600
}

/// Write the stats line at start and on every full hour: the log
/// then holds a history of the counts, which the stats command
/// reports only for the moment it is called.
async fn log_stats_hourly(state: State) {
    loop {
        match persistent_layer(&state.rpc_path).await {
            Ok(layer) => {
                let counts = layer.as_ref().map(|l| layer_counts(constraints_of(l)));
                log::debug!(
                    "{}",
                    stats_line(
                        counts.as_ref(),
                        plan::now_secs(),
                        state.constraint_age.load(Ordering::Relaxed),
                        state.overrides.lock().expect("overrides lock").counts(),
                        state.feedback_writes.load(Ordering::Relaxed),
                    )
                );
            }
            Err(e) => log::debug!("stats: {e}"),
        }
        tokio::time::sleep(Duration::from_secs(secs_until_next_hour(plan::now_secs()))).await;
    }
}

/// Report the plugin's state in one place: what the persistent
/// layer holds (constraints should be the ONLY population; nonzero
/// channel_updates / disabled_nodes / created_channels there would
/// mean something is leaking past the per-request split layers),
/// plus the in-memory stores.  Read-only; the shape is meant to
/// grow fields, not change them.
async fn xrebalance_stats(
    plugin: Plugin<State>,
    _params: serde_json::Value,
) -> Result<serde_json::Value, Error> {
    let state = plugin.state();
    let claims = state.claims.lock().expect("claims lock").len();
    let coalescer = state.coalescer.lock().expect("coalescer lock").len();
    let (policies, disabled_nodes, exclusions) =
        state.overrides.lock().expect("overrides lock").counts();

    let layer = match persistent_layer(&state.rpc_path).await? {
        None => json!({"exists": false}),
        Some(l) => {
            let counts = layer_counts(constraints_of(&l));
            // Nearest-rank percentile, as the contrib layer-summary
            // script computes it.
            let pct = |q: f64| -> u64 {
                match counts.depths.len() {
                    0 => 0,
                    n => counts.depths[(q * (n - 1) as f64).round() as usize],
                }
            };
            let count = |key: &str| l[key].as_array().map(|a| a.len()).unwrap_or(0);
            json!({
                "exists": true,
                "constraints": counts.constraints,
                "constraint_minimums": counts.minimums,
                "constraint_maximums": counts.constraints - counts.minimums,
                "constraint_scidds": counts.depths.len(),
                "dirs_with_max": counts.dirs_with_max,
                "dirs_with_min": counts.dirs_with_min,
                "depth_min": counts.depths.first().copied().unwrap_or(0),
                "depth_median": pct(0.5),
                "depth_p90": pct(0.9),
                "depth_max": counts.depths.last().copied().unwrap_or(0),
                "oldest_constraint": counts.oldest,
                "newest_constraint": counts.newest,
                "channel_updates": count("channel_updates"),
                "disabled_nodes": count("disabled_nodes"),
                "created_channels": count("created_channels"),
                "biases": count("biases"),
            })
        }
    };

    let repeats = {
        let repeats = state.repeats.lock().expect("repeats lock");
        json!({
            "remembered": repeats.len(),
            "skipped": repeats.skipped(),
        })
    };

    Ok(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "options": {
            "constraint_age": state.constraint_age.load(Ordering::Relaxed),
            "override_age": state
                .overrides
                .lock()
                .expect("overrides lock")
                .max_age(),
            "part_wait": state.part_wait_secs.load(Ordering::Relaxed),
            "min_part_msat": state.min_part_msat.load(Ordering::Relaxed),
            "min_probability_percent": state.min_probability_percent.load(Ordering::Relaxed),
            "max_rounds": state.max_rounds.load(Ordering::Relaxed),
            "repeat_wait": state.repeat_wait_secs.load(Ordering::Relaxed),
            "final_cltv": state.final_cltv.load(Ordering::Relaxed),
        },
        "claims": claims,
        "coalescer_entries": coalescer,
        "feedback_writes": state.feedback_writes.load(Ordering::Relaxed),
        "repeats": repeats,
        "overrides": {
            "channel_updates": policies,
            "disabled_nodes": disabled_nodes,
            "exclusions": exclusions,
        },
        "layer": layer,
    }))
}

/// Apply a setconfig change to one of the dynamic options.  Values
/// take effect from the next request or layer write; an error here
/// vetoes the change and lightningd keeps the old value.  The
/// framework's own option map is updated too, so listconfigs stays
/// truthful.
async fn setconfig(
    plugin: Plugin<State>,
    v: serde_json::Value,
) -> Result<serde_json::Value, Error> {
    let name = v["config"]
        .as_str()
        .ok_or_else(|| anyhow!("setconfig: missing config name"))?
        .to_owned();
    let val = &v["val"];
    let value = val
        .as_i64()
        .or_else(|| val.as_str().and_then(|s| s.parse().ok()))
        .ok_or_else(|| anyhow!("{name}: value is not an integer"))?;
    let value = u64::try_from(value).map_err(|_| anyhow!("{name} must not be negative"))?;
    let state = plugin.state();
    match name.as_str() {
        "xrebalance-constraint-age" => {
            state.constraint_age.store(value, Ordering::Relaxed);
            state
                .coalescer
                .lock()
                .expect("coalescer lock")
                .set_aging(value);
        }
        "xrebalance-override-age" => {
            state
                .overrides
                .lock()
                .expect("overrides lock")
                .set_max_age(value);
        }
        "xrebalance-part-wait" => {
            state.part_wait_secs.store(value, Ordering::Relaxed);
        }
        "xrebalance-min-part-msat" => {
            state.min_part_msat.store(value, Ordering::Relaxed);
        }
        "xrebalance-min-probability-percent" => {
            if value > 100 {
                return Err(anyhow!("{name} must be at most 100"));
            }
            state
                .min_probability_percent
                .store(value, Ordering::Relaxed);
        }
        "xrebalance-max-rounds" => {
            if value < 1 {
                return Err(anyhow!("{name} must be at least 1"));
            }
            state.max_rounds.store(value, Ordering::Relaxed);
        }
        "xrebalance-repeat-wait" => {
            state.repeat_wait_secs.store(value, Ordering::Relaxed);
        }
        "xrebalance-final-cltv" => {
            if value < 1 {
                return Err(anyhow!("{name} must be at least 1"));
            }
            state.final_cltv.store(value, Ordering::Relaxed);
        }
        _ => return Err(anyhow!("unknown dynamic option {name}")),
    }
    // Most of these options shape a plan, so the answers remembered
    // under the old value are dropped.
    state.repeats.lock().expect("repeats lock").clear();
    plugin.set_option_str(&name, options::Value::Integer(value as i64))?;
    Ok(json!({}))
}

/// Outcome of matching one arriving HTLC against the claim table.
enum ClaimVerdict {
    /// Ours and whole: the entry was consumed -- each part is an
    /// independent payment, so its claim has exactly one job, and
    /// removing it closes the replay surface once the preimage
    /// becomes public along the settled path.
    Resolve { preimage: String },
    /// Ours, but the HTLC offers less than the part delivers.  The
    /// entry is kept (a whole retry can still settle); the HTLC is
    /// left to lightningd, which fails it -- no invoice exists for
    /// the hash.
    Underpaid {
        expected_msat: u64,
        incoming_msat: u64,
    },
    /// Ours, but the HTLC expires before the block the part's onion
    /// names, or in fewer blocks than min_claim_blocks.  Kept and
    /// left to lightningd, like Underpaid.
    ExpiresTooSoon {
        cltv_expiry: u64,
        onion_cltv: u64,
        blocks_left: i64,
    },
    /// Not ours: pass it down the hook chain untouched.
    Pass,
}

/// Match an arriving HTLC against the claim table: hash AND secret
/// AND amount AND expiry.  Resolving from the hook bypasses
/// lightningd's own final-hop amount check
/// (final_incorrect_htlc_amount), and the last-hop peer relays our
/// onion intact -- secret included -- while choosing the HTLC amount
/// itself.  Settling on hash and secret alone would let that peer
/// offer less than the part delivers, learn the preimage anyway, and
/// claim the full amount from its upstream, keeping the difference.
/// Overpayment settles: the sender loses nothing by it.
///
/// The expiry is checked for the same reason.  A hook resolve also
/// bypasses lightningd's two final-hop expiry checks
/// (final_incorrect_cltv_expiry, and cltv-final blocks to spare),
/// and the last-hop peer chooses the HTLC's expiry as it chooses the
/// amount.  Given the preimage for an HTLC at or near its expiry,
/// that peer could claim from its upstream, leave the HTLC in the
/// channel, and spend it by timeout on-chain.
fn try_claim(
    claims: &mut HashMap<String, Claim>,
    v: &serde_json::Value,
    min_claim_blocks: i64,
) -> ClaimVerdict {
    let Some(hash) = v["htlc"]["payment_hash"].as_str() else {
        return ClaimVerdict::Pass;
    };
    let Some(claim) = claims.get(hash) else {
        return ClaimVerdict::Pass;
    };
    if v["onion"]["payment_secret"].as_str() != Some(claim.payment_secret.as_str()) {
        return ClaimVerdict::Pass;
    }
    // A missing or malformed amount reads as zero: never whole.
    let incoming_msat = v["htlc"]["amount_msat"].as_u64().unwrap_or(0);
    if incoming_msat < claim.amount_msat {
        return ClaimVerdict::Underpaid {
            expected_msat: claim.amount_msat,
            incoming_msat,
        };
    }
    // A missing or malformed expiry field never passes.
    let cltv_expiry = v["htlc"]["cltv_expiry"].as_u64().unwrap_or(0);
    let onion_cltv = v["onion"]["outgoing_cltv_value"]
        .as_u64()
        .unwrap_or(u64::MAX);
    let blocks_left = v["htlc"]["cltv_expiry_relative"]
        .as_i64()
        .unwrap_or(i64::MIN);
    if cltv_expiry < onion_cltv || blocks_left < min_claim_blocks {
        return ClaimVerdict::ExpiresTooSoon {
            cltv_expiry,
            onion_cltv,
            blocks_left,
        };
    }
    let claim = claims.remove(hash).expect("present above");
    ClaimVerdict::Resolve {
        preimage: claim.preimage,
    }
}

/// Claim arriving parts of our own self-payments with the registered
/// preimage; the decision is try_claim's.
async fn htlc_accepted(
    plugin: Plugin<State>,
    v: serde_json::Value,
) -> Result<serde_json::Value, Error> {
    // Unset only while no plan has run, and then no claim exists.
    let min_claim_blocks = plugin
        .state()
        .min_claim_blocks
        .get()
        .copied()
        .unwrap_or(i64::MAX);
    let verdict = {
        let mut claims = plugin.state().claims.lock().expect("claims lock");
        try_claim(&mut claims, &v, min_claim_blocks)
    };
    match verdict {
        ClaimVerdict::Resolve { preimage } => Ok(json!({
            "result": "resolve",
            "payment_key": preimage,
        })),
        ClaimVerdict::Underpaid {
            expected_msat,
            incoming_msat,
        } => {
            log::warn!(
                "not resolving {}: htlc offers {} msat, part delivers {}",
                v["htlc"]["payment_hash"].as_str().unwrap_or("?"),
                eng(incoming_msat),
                eng(expected_msat),
            );
            Ok(json!({"result": "continue"}))
        }
        ClaimVerdict::ExpiresTooSoon {
            cltv_expiry,
            onion_cltv,
            blocks_left,
        } => {
            log::warn!(
                "not resolving {}: htlc expires at block {cltv_expiry}, \
                 {blocks_left} blocks away; the part's onion names block \
                 {onion_cltv} and a claim needs {min_claim_blocks} blocks",
                v["htlc"]["payment_hash"].as_str().unwrap_or("?"),
            );
            Ok(json!({"result": "continue"}))
        }
        ClaimVerdict::Pass => Ok(json!({"result": "continue"})),
    }
}

#[cfg(test)]
mod tests {
    use super::exec::DetachedOutcomeRecord;
    use super::{
        draw_down, eng, layer_counts, percent, secs_until_next_hour, short_duration,
        spec::ChanSpec, stats_line, summarize_rounds, try_claim, Claim, ClaimVerdict, RequestEnd,
        RequestTotals,
    };
    use serde_json::json;
    use std::collections::HashMap;

    /// A detached-part record with every field the fold reads.
    fn record(failed: bool, liquidity_path: Option<Vec<&str>>) -> DetachedOutcomeRecord {
        DetachedOutcomeRecord {
            failed,
            planned_msat: 1_000,
            planned_sent_msat: 1_010,
            source_scid: "100x1x0".into(),
            dest_scid: "300x1x0".into(),
            liquidity_failed_path: liquidity_path
                .map(|p| p.into_iter().map(str::to_owned).collect()),
            created: 0,
        }
    }

    #[test]
    fn failed_record_releases_reservation_and_feeds_retry_ledger() {
        let mut t = RequestTotals {
            pending_msat: 1_000,
            pending_fee_msat: 10,
            source_committed: HashMap::from([("100x1x0".into(), 1_010)]),
            dest_committed: HashMap::from([("300x1x0".into(), 1_000)]),
            ..Default::default()
        };
        t.fold(&record(true, Some(vec!["100x1x0/0", "200x1x0/1"])));
        assert_eq!(t.pending_msat, 0);
        assert_eq!(t.pending_fee_msat, 0);
        assert_eq!(t.parts_failed, 1);
        assert_eq!(t.source_committed, HashMap::from([("100x1x0".into(), 0)]));
        assert_eq!(t.dest_committed, HashMap::from([("300x1x0".into(), 0)]));
        // The path enters the retry-stop ledger at the failed amount,
        // so a later round re-planning it within a fragment is
        // refused by retries_liquidity_failures.
        assert_eq!(
            t.liquidity_failed,
            HashMap::from([(vec!["100x1x0/0".into(), "200x1x0/1".into()], 1_000)])
        );
    }

    #[test]
    fn non_liquidity_failure_releases_but_skips_the_ledger() {
        let mut t = RequestTotals::default();
        t.fold(&record(true, None));
        assert_eq!(t.parts_failed, 1);
        assert!(t.liquidity_failed.is_empty());
    }

    #[test]
    fn completed_record_keeps_reservation_and_counts_complete() {
        let mut t = RequestTotals {
            pending_msat: 1_000,
            pending_fee_msat: 10,
            source_committed: HashMap::from([("100x1x0".into(), 1_010)]),
            dest_committed: HashMap::from([("300x1x0".into(), 1_000)]),
            ..Default::default()
        };
        t.fold(&record(false, None));
        assert_eq!(t.pending_msat, 0);
        assert_eq!(t.delivered_msat, 1_000);
        assert_eq!(t.fee_msat, 10);
        assert_eq!(t.parts_complete, 1);
        // The caps stay drawn: a success has permanently consumed its
        // share of the per-channel limits for this request.
        assert_eq!(
            t.source_committed,
            HashMap::from([("100x1x0".into(), 1_010)])
        );
        assert_eq!(t.dest_committed, HashMap::from([("300x1x0".into(), 1_000)]));
        assert!(t.liquidity_failed.is_empty());
    }

    #[test]
    fn draw_down_shrinks_only_capped_specs() {
        let spec = |scid: &str, max_msat| ChanSpec {
            scid: scid.to_owned(),
            max_msat,
        };
        let mut specs = vec![
            spec("100x1x0", Some(1_000)),
            spec("200x1x0", None),
            spec("300x1x0", Some(500)),
            spec("400x1x0", Some(700)),
        ];
        let committed = HashMap::from([
            ("100x1x0".to_owned(), 400),
            ("200x1x0".to_owned(), 123),
            ("300x1x0".to_owned(), 800),
        ]);
        draw_down(&mut specs, &committed);
        assert_eq!(specs[0].max_msat, Some(600));
        // Uncapped stays uncapped, whatever flowed through it.
        assert_eq!(specs[1].max_msat, None);
        // Overshoot (routing granularity) saturates to exhausted.
        assert_eq!(specs[2].max_msat, Some(0));
        // Untouched targets keep their full cap.
        assert_eq!(specs[3].max_msat, Some(700));
    }

    /// A request that ended with nothing delivered, nothing in
    /// flight and nothing new since its last plan.
    fn settled() -> RequestEnd {
        RequestEnd {
            delivered_msat: 0,
            pending_msat: 0,
            learned_since_plan: false,
            folded_since_plan: false,
            ended_by_error: false,
        }
    }

    // The next identical request would start from the same balances
    // and plan the same: nothing more to explore now.
    #[test]
    fn nothing_moved_and_nothing_new_leaves_nothing_to_explore() {
        assert!(!settled().more_to_explore_now());
    }

    // Each of the five alone gives the next request something
    // different: a moved or reserved balance, a new fact, a
    // reservation given back, or an error in place of an outcome.
    #[test]
    fn any_change_leaves_more_to_explore() {
        let ends = [
            RequestEnd {
                delivered_msat: 1,
                ..settled()
            },
            RequestEnd {
                pending_msat: 1,
                ..settled()
            },
            RequestEnd {
                learned_since_plan: true,
                ..settled()
            },
            RequestEnd {
                folded_since_plan: true,
                ..settled()
            },
            RequestEnd {
                ended_by_error: true,
                ..settled()
            },
        ];
        for end in ends {
            assert!(end.more_to_explore_now());
        }
    }

    #[test]
    fn summarize_counts_across_rounds() {
        let rounds = vec![
            json!({"parts": [
                {"status": "failed", "planned_msat": 100, "hops_short": 2},
                {"status": "complete", "planned_msat": 200},
            ]}),
            json!({"parts": [
                {"status": "pending", "planned_msat": 300},
            ]}),
            // A no-route round carries an empty parts array.
            json!({"parts": []}),
        ];
        // The "pending" part of the saved round completed after the
        // round closed: folded into the totals, not pending anymore.
        let totals = RequestTotals {
            delivered_msat: 200 + 300,
            fee_msat: 3,
            parts_complete: 1,
            ..Default::default()
        };
        let s = summarize_rounds(&rounds, &totals, 0);
        assert_eq!(s["rounds"], 3);
        assert_eq!(s["parts"], 3);
        assert_eq!(s["parts_complete"], 2);
        assert_eq!(s["parts_failed"], 1);
        assert_eq!(s["parts_pending"], 0);
        assert_eq!(s["delivered_msat"], 500);
        assert_eq!(s["fee_msat"], 3);
        assert_eq!(s["pending_msat"], 0);
        // Something landed: no miss to report.
        assert!(s.get("closest_miss").is_none());
    }

    #[test]
    fn summarize_closest_miss_fewest_hops_then_largest() {
        let rounds = vec![json!({"parts": [
            {"status": "failed", "planned_msat": 500_000, "hops_short": 3,
             "erring_scidd": "1x1x1/0", "failcode": 4103},
            {"status": "failed", "planned_msat": 100_000, "hops_short": 2,
             "erring_scidd": "2x2x2/1", "failcode": 4103},
            {"status": "failed", "planned_msat": 250_000, "hops_short": 2,
             "erring_scidd": "3x3x3/0", "failcode": 16394},
            // No failure geometry recorded: never the closest miss.
            {"status": "failed", "planned_msat": 900_000},
        ]})];
        let s = summarize_rounds(&rounds, &RequestTotals::default(), 0);
        let miss = &s["closest_miss"];
        assert_eq!(miss["hops_short"], 2);
        assert_eq!(miss["planned_msat"], 250_000);
        assert_eq!(miss["erring_scidd"], "3x3x3/0");
        assert_eq!(miss["failcode"], 16394); // 0x400a
        assert_eq!(miss["failcode_name"], "UNKNOWN_NEXT_PEER");
    }

    #[test]
    fn summarize_no_miss_while_parts_pend() {
        let rounds = vec![json!({"parts": [
            {"status": "failed", "planned_msat": 100, "hops_short": 1},
            {"status": "pending", "planned_msat": 200},
        ]})];
        // One part is genuinely still in flight.
        let totals = RequestTotals {
            pending_msat: 200,
            ..Default::default()
        };
        let s = summarize_rounds(&rounds, &totals, 1);
        assert!(s.get("closest_miss").is_none());
    }

    #[test]
    fn summarize_reports_miss_once_reconciled_pending_drains() {
        // Every detached part reached a terminal state: the saved
        // rounds still say "pending", the reconciled record does not,
        // and the miss -- the part that came nearest to landing -- is
        // visible.
        let rounds = vec![json!({"parts": [
            {"status": "failed", "planned_msat": 100, "hops_short": 1,
             "erring_scidd": "1x1x1/0", "failcode": 4103},
            {"status": "pending", "planned_msat": 200},
        ]})];
        let totals = RequestTotals {
            parts_failed: 1,
            ..Default::default()
        };
        let s = summarize_rounds(&rounds, &totals, 0);
        assert_eq!(s["parts_pending"], 0);
        assert_eq!(s["parts_failed"], 2);
        assert_eq!(s["closest_miss"]["hops_short"], 1);
    }

    #[test]
    fn eng_groups_digits() {
        assert_eq!(eng(0), "0");
        assert_eq!(eng(999), "999");
        assert_eq!(eng(1000), "1_000");
        assert_eq!(eng(10005958), "10_005_958");
        assert_eq!(eng(u64::MAX), "18_446_744_073_709_551_615");
    }

    #[test]
    fn percent_renders_ppm() {
        assert_eq!(percent(0), "0.0");
        assert_eq!(percent(5), "0.0");
        assert_eq!(percent(12_345), "1.2");
        assert_eq!(percent(900_000), "90.0");
        assert_eq!(percent(1_000_000), "100.0");
    }

    fn hash() -> String {
        "aa".repeat(32)
    }

    fn secret() -> String {
        "22".repeat(32)
    }

    fn one_claim(amount_msat: u64) -> HashMap<String, Claim> {
        let mut claims = HashMap::new();
        claims.insert(
            hash(),
            Claim {
                preimage: "11".repeat(32),
                payment_secret: secret(),
                amount_msat,
                created: 0,
            },
        );
        claims
    }

    /// The min_claim_blocks the tests claim under.
    const MIN_BLOCKS: i64 = 18;

    /// An HTLC with the expiry its onion names, 40 blocks away.
    fn htlc(hash: &str, secret: &str, amount_msat: u64) -> serde_json::Value {
        expiring(hash, secret, amount_msat, 1040, 40)
    }

    /// An HTLC whose onion names block 1040, expiring at cltv_expiry,
    /// blocks_left from the current block.
    fn expiring(
        hash: &str,
        secret: &str,
        amount_msat: u64,
        cltv_expiry: u64,
        blocks_left: i64,
    ) -> serde_json::Value {
        json!({
            "htlc": {
                "payment_hash": hash,
                "amount_msat": amount_msat,
                "cltv_expiry": cltv_expiry,
                "cltv_expiry_relative": blocks_left,
            },
            "onion": {"payment_secret": secret, "outgoing_cltv_value": 1040},
        })
    }

    #[test]
    fn whole_htlc_resolves_and_consumes_the_claim() {
        let mut claims = one_claim(1000);
        let v = htlc(&hash(), &secret(), 1000);
        match try_claim(&mut claims, &v, MIN_BLOCKS) {
            ClaimVerdict::Resolve { preimage } => {
                assert_eq!(preimage, "11".repeat(32))
            }
            _ => panic!("expected resolve"),
        }
        assert!(claims.is_empty());
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Pass
        ));
    }

    #[test]
    fn overpaying_htlc_resolves() {
        let mut claims = one_claim(1000);
        let v = htlc(&hash(), &secret(), 1001);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Resolve { .. }
        ));
    }

    #[test]
    fn short_htlc_is_refused_and_the_claim_kept() {
        let mut claims = one_claim(1000);
        let v = htlc(&hash(), &secret(), 999);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Underpaid {
                expected_msat: 1000,
                incoming_msat: 999,
            }
        ));
        let v = htlc(&hash(), &secret(), 1000);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Resolve { .. }
        ));
    }

    #[test]
    fn missing_amount_reads_as_zero() {
        let mut claims = one_claim(1000);
        let v = json!({
            "htlc": {"payment_hash": hash()},
            "onion": {"payment_secret": secret()},
        });
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Underpaid {
                incoming_msat: 0,
                ..
            }
        ));
        assert_eq!(claims.len(), 1);
    }

    #[test]
    fn expiry_below_the_onions_is_refused_and_the_claim_kept() {
        let mut claims = one_claim(1000);
        let v = expiring(&hash(), &secret(), 1000, 1039, 39);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::ExpiresTooSoon {
                cltv_expiry: 1039,
                onion_cltv: 1040,
                blocks_left: 39,
            }
        ));
        let v = htlc(&hash(), &secret(), 1000);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Resolve { .. }
        ));
    }

    #[test]
    fn expiry_above_the_onions_resolves() {
        let mut claims = one_claim(1000);
        let v = expiring(&hash(), &secret(), 1000, 1041, 41);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Resolve { .. }
        ));
    }

    #[test]
    fn too_few_blocks_left_is_refused() {
        // The expiry the onion names, delivered late: one block
        // short of the minimum, then exactly at it.
        let mut claims = one_claim(1000);
        let v = expiring(&hash(), &secret(), 1000, 1040, MIN_BLOCKS - 1);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::ExpiresTooSoon { .. }
        ));
        assert_eq!(claims.len(), 1);
        let v = expiring(&hash(), &secret(), 1000, 1040, MIN_BLOCKS);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Resolve { .. }
        ));
    }

    #[test]
    fn expired_htlc_is_refused() {
        let mut claims = one_claim(1000);
        let v = expiring(&hash(), &secret(), 1000, 1040, -3);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::ExpiresTooSoon {
                blocks_left: -3,
                ..
            }
        ));
        assert_eq!(claims.len(), 1);
    }

    #[test]
    fn missing_expiry_fields_never_resolve() {
        let whole = htlc(&hash(), &secret(), 1000);
        for (object, field) in [
            ("htlc", "cltv_expiry"),
            ("htlc", "cltv_expiry_relative"),
            ("onion", "outgoing_cltv_value"),
        ] {
            let mut claims = one_claim(1000);
            let mut v = whole.clone();
            v[object].as_object_mut().expect("object").remove(field);
            assert!(
                matches!(
                    try_claim(&mut claims, &v, MIN_BLOCKS),
                    ClaimVerdict::ExpiresTooSoon { .. }
                ),
                "without {object}.{field}"
            );
            assert_eq!(claims.len(), 1);
        }
    }

    #[test]
    fn unset_minimum_never_resolves() {
        let mut claims = one_claim(1000);
        let v = htlc(&hash(), &secret(), 1000);
        assert!(matches!(
            try_claim(&mut claims, &v, i64::MAX),
            ClaimVerdict::ExpiresTooSoon { .. }
        ));
    }

    #[test]
    fn wrong_secret_passes_and_the_claim_kept() {
        let mut claims = one_claim(1000);
        let v = htlc(&hash(), &"33".repeat(32), 1000);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Pass
        ));
        assert_eq!(claims.len(), 1);
    }

    #[test]
    fn unknown_hash_passes() {
        let mut claims = one_claim(1000);
        let v = htlc(&"bb".repeat(32), &secret(), 1000);
        assert!(matches!(
            try_claim(&mut claims, &v, MIN_BLOCKS),
            ClaimVerdict::Pass
        ));
    }

    #[test]
    fn layer_counts_split_directions_by_bound() {
        let constraints = [
            json!({"short_channel_id_dir": "1x1x1/0", "maximum_msat": 5, "timestamp": 100}),
            json!({"short_channel_id_dir": "1x1x1/0", "maximum_msat": 4, "timestamp": 130}),
            json!({"short_channel_id_dir": "1x1x1/0", "minimum_msat": 2, "timestamp": 110}),
            json!({"short_channel_id_dir": "2x2x2/1", "minimum_msat": 9, "timestamp": 120}),
        ];
        let counts = layer_counts(&constraints);
        assert_eq!(counts.constraints, 4);
        assert_eq!(counts.minimums, 2);
        assert_eq!(counts.dirs_with_max, 1);
        assert_eq!(counts.dirs_with_min, 2);
        assert_eq!(counts.depths, vec![1, 3]);
        assert_eq!((counts.oldest, counts.newest), (Some(100), Some(130)));

        let empty = layer_counts(&[]);
        assert_eq!(empty.constraints, 0);
        assert!(empty.depths.is_empty());
        assert_eq!((empty.oldest, empty.newest), (None, None));
    }

    #[test]
    fn stats_line_names_the_counts_as_the_stats_command_does() {
        let constraints = [
            json!({"short_channel_id_dir": "1x1x1/0", "maximum_msat": 5, "timestamp": 100}),
            json!({"short_channel_id_dir": "2x2x2/1", "minimum_msat": 9, "timestamp": 120}),
        ];
        let counts = layer_counts(&constraints);
        assert_eq!(
            stats_line(Some(&counts), 150, 21600, (3, 1, 7), 42),
            "stats: layer constraints=2 constraint_scidds=2 dirs_with_max=1 dirs_with_min=1 \
             oldest_constraint_age=50 newest_constraint_age=30 constraint_age=21600; \
             overrides exclusions=7 channel_updates=3 disabled_nodes=1; feedback_writes=42",
        );
        // An empty layer has no ages to report.
        assert_eq!(
            stats_line(Some(&layer_counts(&[])), 150, 21600, (0, 0, 0), 0),
            "stats: layer constraints=0 constraint_scidds=0 dirs_with_max=0 dirs_with_min=0 \
             constraint_age=21600; \
             overrides exclusions=0 channel_updates=0 disabled_nodes=0; feedback_writes=0",
        );
        assert_eq!(
            stats_line(None, 150, 21600, (0, 0, 0), 0),
            "stats: layer absent; \
             overrides exclusions=0 channel_updates=0 disabled_nodes=0; feedback_writes=0",
        );
    }

    #[test]
    fn short_duration_is_seconds_then_whole_minutes() {
        assert_eq!(short_duration(0), "0s");
        assert_eq!(short_duration(59), "59s");
        assert_eq!(short_duration(60), "1m");
        assert_eq!(short_duration(1_799), "29m");
    }

    #[test]
    fn next_hour_is_at_most_an_hour_away() {
        assert_eq!(secs_until_next_hour(7200), 3600);
        assert_eq!(secs_until_next_hour(7201), 3599);
        assert_eq!(secs_until_next_hour(10799), 1);
    }
}

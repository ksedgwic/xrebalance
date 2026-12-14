//! Route planning: the client-side node split.
//!
//! askrene's getroutes rejects source == destination, so a circular
//! self-rebalance query is reshaped into a regular s -> t problem
//! inside a per-request layer this module owns:
//!
//!   - a fake "us_in" node id stands in for our own inbound side;
//!   - every destination channel's (peer -> us) direction gets a
//!     mirror (peer -> us_in) channel with a caller-allocated fake
//!     scid, the real direction's fee/cltv policy, and capacity set
//!     to the channel's actual receivable (local truth askrene's
//!     own gossip view cannot know), bounded by the caller's
//!     per-destination cap, with htlc_minimum raised to the
//!     fragment floor (xrebalance-min-part-msat);
//!   - every real (peer -> us) direction is disabled, so no flow
//!     can enter or transit the real us;
//!   - every (us -> peer) direction not named in sources is
//!     disabled, pinning the drain side; a source's optional cap
//!     becomes an extra max constraint on its drain direction;
//!   - getroutes runs source=us, destination=us_in.
//!
//! The final hop of each returned route crosses a mirror scid we
//! allocated, so we translate it back to the real return channel
//! before anyone else sees it.  The split layer is listed LAST in
//! the getroutes layers so its masks override auto.localchans (an
//! update-only layer entry ordered before the auto.localchans add
//! would silently suppress the channel instead).

use crate::exec::scid_of;
use anyhow::{anyhow, Error};
use cln_rpc::ClnRpc;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::repeat::Balance;
use crate::spec::{bound_with_unit_slack, flow_unit_msat, unit_headroom_msat, ChanSpec};
use crate::{State, XRebalanceParams};

/// The stand-in destination node id.  Not a valid curve point; must
/// merely be distinct from every real node id (byte 1 == 0x00 makes
/// a gossip collision effectively impossible).
const FAKE_US_IN: &str = "0200000000000000000000000000000000000000000000000000000000000000ff";

/// Mirror scids are allocated in this block: far above the real
/// chain tip for decades, so they cannot collide with gossip.
const MIRROR_BLOCK: u64 = 16_000_000;

/// The persistent layer holding learned constraints across requests.
pub const PERSISTENT_LAYER: &str = "xrebalance";

/// The outcome of planning: translated, sendpay-ready routes.
pub struct PlanResult {
    /// The amount planning settled on: the request clamped to what
    /// the channels can carry under their caps -- min(amount,
    /// source bounds less the fee budget, destination bounds), each
    /// channel's bound being min(cap, live liquidity) -- and then,
    /// when no route existed at that amount, descended by the
    /// ladder to what the network could actually carry.
    pub effective_amount_msat: u64,
    pub maxfee_msat: u64,
    pub delivered_msat: u64,
    pub fee_msat: u64,
    /// getroutes routes with final hops translated to real channels.
    pub routes: Vec<Value>,
    /// real scidd -> the scid to name in the onion instead.  An
    /// unannounced channel's peer rejects forwarding by real scid
    /// (option_scid_alias privacy); the alias it assigned us --
    /// listpeerchannels alias.remote, the same value route hints
    /// carry -- must go in the onion.  Responses and notifications
    /// keep the real scid; only the onion sees the alias.
    pub onion_scids: HashMap<String, String>,
    /// Set when the solve was infeasible (routes empty).
    pub detail: Option<String>,
}

/// Render a PlanResult as the dryrun response.
pub fn dryrun_response(params: &XRebalanceParams, plan: &PlanResult) -> Value {
    json!({
        "status": "planned",
        "label": params.label,
        "dryrun": true,
        "amount_msat": params.amount_msat,
        "effective_amount_msat": plan.effective_amount_msat,
        "maxfee_msat": plan.maxfee_msat,
        "delivered_msat": plan.delivered_msat,
        "fee_msat": plan.fee_msat,
        "fee_ppm": fee_ppm(plan.fee_msat, plan.delivered_msat),
        "routes": plan.routes,
        "detail": plan.detail,
    })
}

/// One usable channel from listpeerchannels.
struct Chan {
    peer_id: String,
    spendable_msat: u64,
    receivable_msat: u64,
    /// The channel's capacity.
    total_msat: u64,
    /// The peer's advertised policy toward us, if known.
    remote_update: Option<Value>,
    /// The alias the peer assigned for onions naming this channel
    /// (present and required for unannounced channels).
    onion_scid: Option<String>,
    /// Outgoing HTLC slots left: the node's max_accepted_htlcs less
    /// the HTLCs we have in flight on the channel, forwards and
    /// earlier parts included.  channeld refuses the add past the
    /// limit ("Too many HTLCs") before the part leaves.
    free_htlc_slots: u32,
}

/// BOLT 7 direction: 0 if `from` is the lexicographically lesser id.
fn dir(from: &str, to: &str) -> u64 {
    if from < to {
        0
    } else {
        1
    }
}

/// Effective fee rate in ppm of what was delivered; None until
/// anything is.
pub fn fee_ppm(fee_msat: u64, delivered_msat: u64) -> Option<u64> {
    if delivered_msat == 0 {
        return None;
    }
    Some((u128::from(fee_msat) * 1_000_000 / u128::from(delivered_msat)) as u64)
}

/// Whether one part's fee honors the caller's fee rate
/// (maxfee_msat / amount_msat) on the amount the part delivers.
fn part_within_rate(
    fee_msat: u64,
    delivered_msat: u64,
    maxfee_msat: u64,
    amount_msat: u64,
) -> bool {
    u128::from(fee_msat) * u128::from(amount_msat)
        <= u128::from(maxfee_msat) * u128::from(delivered_msat)
}

/// lightningd's sendpay crashes (SIGSEGV in serialize_onionpacket)
/// when a route's per-hop TLV payloads overflow the fixed 1300-byte
/// onion: create_onionpacket returns NULL and lightningd/pay.c uses
/// it unchecked.  Observed at 25 and 26 hops in production.  The
/// real limit is payload bytes, not hops; 20 leaves comfortable
/// margin.  Remove once CLN rejects the route instead of crashing.
const MAX_SAFE_HOPS: usize = 20;

/// Whether one part's route is short enough to fit the onion.
fn part_within_length(n_hops: usize) -> bool {
    n_hops <= MAX_SAFE_HOPS
}

/// Whether one part's success estimate meets the probability floor.
/// A floor of 0 admits every part; a route without an estimate is
/// never dropped for lacking one.
fn part_within_probability(probability_ppm: Option<u64>, floor_ppm: u64) -> bool {
    probability_ppm.is_none_or(|prob| prob >= floor_ppm)
}

/// A route's path as the sequence of its channel directions, the
/// identity a later plan's route is matched on against this
/// request's failures.
pub fn route_path(route: &Value) -> Vec<String> {
    route["path"]
        .as_array()
        .map(|hops| {
            hops.iter()
                .map(|hop| {
                    hop["short_channel_id_dir"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// How far below a failed amount a route on the same path still
/// counts as a retry: a fragment, the smallest amount a plan deals
/// in, or two flow units of the amount solved for if that is more.
/// The solver steps one unit under a bound; two leaves a margin.
pub fn retry_tolerance_msat(fragment_msat: u64, solved_msat: u64) -> u64 {
    let two_units = flow_unit_msat(solved_msat).map_or(0, |unit| unit.saturating_mul(2));
    fragment_msat.max(two_units)
}

/// Whether every planned route retries a path this request already
/// failed for liquidity, delivering no less than that failure's
/// amount less the tolerance.  A liquidity failure at X teaches the
/// solver that the channel carries less than X, which askrene stores
/// as at most X - 1, so the next solve can plan the same path a
/// little lower, and would again after that failure: one msat lower
/// or one flow unit lower, depending on the askrene version.  A plan
/// with a route on an untried path, or on a tried path more than the
/// tolerance below the failure, is worth sending.
pub fn retries_liquidity_failures(
    routes: &[Value],
    failed: &HashMap<Vec<String>, u64>,
    tolerance_msat: u64,
) -> bool {
    !routes.is_empty()
        && routes.iter().all(|route| {
            let delivered = route["path"]
                .as_array()
                .and_then(|hops| hops.last())
                .and_then(|hop| hop["amount_out_msat"].as_u64())
                .unwrap_or(0);
            failed
                .get(&route_path(route))
                .is_some_and(|&failed_msat| delivered >= failed_msat.saturating_sub(tolerance_msat))
        })
}

/// Outgoing HTLC slots left per channel of ours this round, one taken
/// per planned part leaving through it.
struct HtlcSlots(HashMap<String, u32>);

impl HtlcSlots {
    /// Take a slot on `scid`; false when the channel has none left.
    /// A channel not in the ledger is not limited here.
    fn take(&mut self, scid: &str) -> bool {
        match self.0.get_mut(scid) {
            Some(0) => false,
            Some(free) => {
                *free -= 1;
                true
            }
            None => true,
        }
    }
}

/// The detail string for a plan whose every part was pruned: names
/// the one reason when there is only one, the count per reason
/// otherwise.
fn all_pruned_detail(
    n_solved: usize,
    long: usize,
    over_rate: usize,
    under_prob: usize,
    no_slot: usize,
) -> String {
    if over_rate == n_solved {
        return format!("all {n_solved} planned parts exceeded the fee rate cap");
    }
    if under_prob == n_solved {
        return format!("all {n_solved} planned parts were under the probability floor");
    }
    if no_slot == n_solved {
        return format!("all {n_solved} planned parts had no free HTLC slot on their first hop");
    }
    let reasons: Vec<String> = [
        (long, format!("over {MAX_SAFE_HOPS} hops")),
        (over_rate, "over the fee rate cap".to_owned()),
        (under_prob, "under the probability floor".to_owned()),
        (
            no_slot,
            "without a free HTLC slot on their first hop".to_owned(),
        ),
    ]
    .into_iter()
    .filter(|(count, _)| *count > 0)
    .map(|(count, reason)| format!("{count} {reason}"))
    .collect();
    format!(
        "all {n_solved} planned parts pruned: {}",
        reasons.join(", ")
    )
}

/// Normalize a route's hops to the v26.06 field set.
///
/// CLN v26.06 gave each hop explicit in/out fields (node_id_out,
/// amount_in_msat / amount_out_msat, cltv_in / cltv_out) and
/// deprecated the old trio (next_node_id, amount_msat, delay) --
/// all a stock v26.04 hop carries.  The plugin reads the new names
/// only, so without this every v26.04 request would die at the
/// final-hop check with a misleading "does not end at the split
/// node".  When the new fields are missing they are derived from
/// the trio -- an identity, not a guess: the old amount_msat and
/// delay ARE the hop's in-amount and in-cltv, the next hop's
/// in-values are this hop's out-values, and the final hop's
/// out-values are the route's delivered amount_msat and final_cltv
/// (both required in the v26.04 schema).
///
/// The trio is then dropped from every hop, whatever the server
/// version: nothing here reads it, the v26.06 schema slates it for
/// removal in v27.06, and the final hop's next_node_id would
/// otherwise carry the split node id into responses after
/// node_id_out is rewritten to us.  Callers see one hop shape on
/// every CLN.
fn normalize_hops(route: &mut Value) {
    let Some(path) = route["path"].as_array() else {
        return;
    };
    let legacy = path.iter().any(|hop| hop.get("node_id_out").is_none());
    // Each hop's out-values are the next hop's in-values; the last
    // hop's are the route's own delivered amount and final cltv.
    let mut outs: Vec<(Value, Value)> = if legacy {
        let mut outs: Vec<_> = path
            .iter()
            .skip(1)
            .map(|hop| (hop["amount_msat"].clone(), hop["delay"].clone()))
            .collect();
        outs.push((route["amount_msat"].clone(), route["final_cltv"].clone()));
        outs
    } else {
        Vec::new()
    };
    let Some(path) = route["path"].as_array_mut() else {
        return;
    };
    for (i, hop) in path.iter_mut().enumerate() {
        if legacy {
            let (amount_out, cltv_out) = std::mem::take(&mut outs[i]);
            hop["node_id_out"] = hop["next_node_id"].clone();
            hop["amount_in_msat"] = hop["amount_msat"].clone();
            hop["cltv_in"] = hop["delay"].clone();
            hop["amount_out_msat"] = amount_out;
            hop["cltv_out"] = cltv_out;
        }
        if let Some(fields) = hop.as_object_mut() {
            for key in ["next_node_id", "amount_msat", "delay"] {
                fields.remove(key);
            }
        }
    }
}

pub(crate) fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before epoch")
        .as_secs()
}

async fn call(rpc: &mut ClnRpc, method: &str, params: Value) -> Result<Value, Error> {
    rpc.call_raw::<Value, Value>(method, &params)
        .await
        .map_err(|e| anyhow!("{method}: {e}"))
}

/// A liquidity fact about a channel direction, in the terms of
/// askrene-inform-channel: `Constrained` at an amount that could not
/// pass, `Unconstrained` at an amount the direction carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inform {
    Constrained,
    Unconstrained,
}

impl Inform {
    pub fn as_str(self) -> &'static str {
        match self {
            Inform::Constrained => "constrained",
            Inform::Unconstrained => "unconstrained",
        }
    }
}

const CONSTRAIN_CHANNEL: &str = "askrene-constrain-channel";
const INFORM_CHANNEL: &str = "askrene-inform-channel";
/// JSON-RPC "method not found": lightningd's answer for a command it
/// does not have.
const METHOD_NOT_FOUND: i32 = -32601;

/// The askrene call that writes one liquidity fact into a layer.
/// Where the node has askrene-constrain-channel it is used, since
/// askrene-inform-channel is deprecated there.  The two write the
/// same constraint: the newer command takes the bound itself, the
/// older one the amount that could not pass, one msat above the
/// bound.  The older command also adds the direction's current
/// askrene reservations to that amount and the newer one does not:
/// while another caller's payment is pending on the direction, the
/// bound written through the newer command is lower by that
/// reservation.
fn inform_request(
    constrain_channel: bool,
    layer: &str,
    scidd: &str,
    amount_msat: u64,
    inform: Inform,
) -> (&'static str, Value) {
    if !constrain_channel {
        return (
            INFORM_CHANNEL,
            json!({
                "layer": layer,
                "short_channel_id_dir": scidd,
                "amount_msat": amount_msat,
                "inform": inform.as_str(),
            }),
        );
    }
    let (bound_msat, upper) = match inform {
        Inform::Constrained => (amount_msat.saturating_sub(1), true),
        Inform::Unconstrained => (amount_msat, false),
    };
    (
        CONSTRAIN_CHANNEL,
        json!({
            "layer": layer,
            "short_channel_id_dir": scidd,
            "amount_msat": bound_msat,
            "upper": upper,
        }),
    )
}

/// Whether the node has askrene-constrain-channel.  Asked once: the
/// plugin does not outlive the lightningd that answered.
async fn has_constrain_channel(state: &State, rpc: &mut ClnRpc) -> Result<bool, Error> {
    if let Some(known) = state.constrain_channel.get() {
        return Ok(*known);
    }
    let known = match rpc
        .call_raw::<Value, Value>("help", &json!({"command": CONSTRAIN_CHANNEL}))
        .await
    {
        Ok(_) => true,
        Err(e) if e.code == Some(METHOD_NOT_FOUND) => false,
        Err(e) => return Err(anyhow!("help {CONSTRAIN_CHANNEL}: {e}")),
    };
    log::debug!(
        "liquidity facts are written with {}",
        if known {
            CONSTRAIN_CHANNEL
        } else {
            INFORM_CHANNEL
        }
    );
    let _ = state.constrain_channel.set(known);
    Ok(known)
}

/// Write one liquidity fact about a channel direction into a layer.
pub async fn inform_channel(
    rpc: &mut ClnRpc,
    state: &State,
    layer: &str,
    scidd: &str,
    amount_msat: u64,
    inform: Inform,
) -> Result<Value, Error> {
    let constrain_channel = has_constrain_channel(state, rpc).await?;
    let (method, params) = inform_request(constrain_channel, layer, scidd, amount_msat, inform);
    call(rpc, method, params).await
}

/// Run the planning pipeline.
pub async fn plan(state: &State, params: &XRebalanceParams) -> Result<PlanResult, Error> {
    let mut rpc = ClnRpc::new(&state.rpc_path)
        .await
        .map_err(|e| anyhow!("connecting to lightningd rpc: {e}"))?;

    let info = call(&mut rpc, "getinfo", json!({})).await?;
    let self_id = info["id"]
        .as_str()
        .ok_or_else(|| anyhow!("getinfo: missing id"))?
        .to_owned();
    let _ = state.self_id.set(self_id.clone());

    let min_claim_blocks = match state.min_claim_blocks.get() {
        Some(blocks) => *blocks,
        None => {
            let conf = call(&mut rpc, "listconfigs", json!({"config": "cltv-final"})).await?;
            let blocks = conf["configs"]["cltv-final"]["value_int"]
                .as_i64()
                .ok_or_else(|| anyhow!("listconfigs: missing cltv-final"))?;
            let _ = state.min_claim_blocks.set(blocks);
            blocks
        }
    };
    // A returning part arrives final_cltv blocks from its expiry, or
    // fewer: below the minimum none would be claimed.
    let final_cltv = state.final_cltv.load(Ordering::Relaxed);
    if i64::try_from(final_cltv).unwrap_or(i64::MAX) < min_claim_blocks {
        return Err(anyhow!(
            "xrebalance-final-cltv {final_cltv} is below lightningd's \
             cltv-final {min_claim_blocks}: no returning part would be claimed"
        ));
    }

    let local = local_channels(&mut rpc).await?;
    let chans = &local.usable;
    for spec in params.sources.iter().chain(&params.destinations) {
        let scid = &spec.scid;
        if !chans.contains_key(scid) {
            return Err(anyhow!(
                "unknown channel {scid}: not ours, or not in CHANNELD_NORMAL"
            ));
        }
    }
    for spec in &params.destinations {
        if chans[&spec.scid].remote_update.is_none() {
            return Err(anyhow!(
                "destination {}: peer's channel_update not yet seen; \
                 cannot mirror its policy",
                spec.scid,
            ));
        }
    }

    // Clamp the requested amount to what the channels can carry:
    // more than this is infeasible by local arithmetic alone, and
    // the ppm fee budget must price the movable amount, not the ask.
    let src_bound = params
        .sources
        .iter()
        .map(|s| s.capped(chans[&s.scid].spendable_msat))
        .fold(0u64, u64::saturating_add);
    let dst_bound = params
        .destinations
        .iter()
        .map(|d| d.capped(chans[&d.scid].receivable_msat))
        .fold(0u64, u64::saturating_add);
    // The source bound carries the fees too: what crosses a source
    // channel is delivered PLUS everything downstream hops charge.
    // Clamping delivery to the raw bound would go infeasible at the
    // margin, so the fee budget is set aside on the source side
    // first (worst case: every budgeted msat is spent).  The
    // destination side needs no headroom -- the last hop delivers
    // net of fees.
    let after_fees = |bound: u64| match (params.maxfee_msat, params.maxfee_ppm) {
        (Some(msat), None) => bound.saturating_sub(msat),
        (None, Some(ppm)) => {
            u64::try_from(u128::from(bound) * 1_000_000 / (1_000_000 + u128::from(ppm)))
                .expect("shrunk from a u64")
        }
        _ => unreachable!("validated by caller"),
    };
    // The solver draws on each source in whole flow units (spec.rs,
    // unit_headroom_msat), so the summed bounds overstate what it
    // can draw by up to two units per source, and an ask clamped to
    // the bare sum fails its top rung.  The unit headroom comes off
    // the source side as well, sized from the ask before it (its
    // unit is no smaller than the final one, so the room suffices).
    let unit_headroom = unit_headroom_msat(
        params.sources.len(),
        params.amount_msat.min(after_fees(src_bound)).min(dst_bound),
    );
    let src_movable = after_fees(src_bound.saturating_sub(unit_headroom));
    let amount_msat = params.amount_msat.min(src_movable).min(dst_bound);
    if amount_msat < params.amount_msat {
        log::debug!(
            "req {}: amount clamped to {}msat (requested {}, sources \
             carry {} after fee and unit headroom, destinations carry {})",
            params.label.as_deref().unwrap_or("?"),
            crate::eng(amount_msat),
            crate::eng(params.amount_msat),
            crate::eng(src_movable),
            crate::eng(dst_bound),
        );
    }

    let maxfee_msat = match (params.maxfee_msat, params.maxfee_ppm) {
        (Some(msat), None) => msat,
        (None, Some(ppm)) => u64::try_from(u128::from(amount_msat) * u128::from(ppm) / 1_000_000)
            .map_err(|_| anyhow!("maxfee_ppm overflow"))?,
        _ => unreachable!("validated by caller"),
    };

    if amount_msat == 0 {
        let side = if src_movable == 0 && dst_bound == 0 {
            "sources (after fee and unit headroom) and destinations leave"
        } else if src_movable == 0 {
            "sources (after fee and unit headroom) leave"
        } else {
            "destinations leave"
        };
        return Ok(PlanResult {
            effective_amount_msat: 0,
            maxfee_msat,
            delivered_msat: 0,
            fee_msat: 0,
            routes: vec![],
            onion_scids: HashMap::new(),
            detail: Some(format!(
                "nothing can move: the {side} nothing within their limits"
            )),
        });
    }

    if ensure_persistent_layer(&mut rpc).await? {
        // The layer was absent (fresh node, or an external
        // askrene-remove-layer): anything the coalescer remembers
        // having written is gone with it, and so is what the
        // remembered requests were planned against.
        state.coalescer.lock().expect("coalescer lock").clear();
        state.repeats.lock().expect("repeats lock").clear();
    }
    let cutoff = now_secs().saturating_sub(state.constraint_age.load(Ordering::Relaxed));
    call(
        &mut rpc,
        "askrene-age",
        json!({"layer": PERSISTENT_LAYER, "cutoff": cutoff}),
    )
    .await?;

    // Build the per-request split layer; whatever happens afterward,
    // remove it before returning.  The name must be unique per
    // request: concurrent requests sharing a scratch layer would
    // read each other's masks and race the removal.  The sequence
    // number disambiguates within one second, the pid across plugin
    // restarts, the timestamp across pid reuse.
    static REQ_SEQ: AtomicU64 = AtomicU64::new(0);
    let split = format!(
        "xrebalance-req-{:x}-{}-{}",
        now_secs(),
        std::process::id(),
        REQ_SEQ.fetch_add(1, Ordering::Relaxed),
    );
    call(&mut rpc, "askrene-create-layer", json!({"layer": split})).await?;
    let result = plan_in_layer(
        &mut rpc,
        state,
        &split,
        &self_id,
        chans,
        &local.fence,
        params,
        amount_msat,
        maxfee_msat,
    )
    .await;
    // Best-effort cleanup; planning outcome takes precedence.
    let _ = call(&mut rpc, "askrene-remove-layer", json!({"layer": split})).await;
    result
}

/// Write the still-young learned overrides (overrides.rs) into a
/// request layer: policy refreshes as channel updates, failed
/// forwarders as node disables, exclusions as 1msat constraints.
/// Best-effort per entry -- a channel gone from gossip since we
/// learned about it must not fail the plan, it just stops
/// benefiting from the override.  One debug line per plan says
/// what was written, and each entry askrene refused is logged with
/// its error, so an override that fails to reach the solver is
/// visible in the log.
async fn apply_overrides(rpc: &mut ClnRpc, state: &State, layer: &str, req: &str) {
    let snap = state
        .overrides
        .lock()
        .expect("overrides lock")
        .snapshot(now_secs());
    let (n_policies, n_nodes, n_exclusions) = (
        snap.policies.len(),
        snap.disabled_nodes.len(),
        snap.exclusions.len(),
    );
    let mut refused = 0usize;
    for (scidd, cu) in snap.policies {
        if let Err(e) = call(
            rpc,
            "askrene-update-channel",
            json!({
                "layer": layer,
                "short_channel_id_dir": scidd,
                "enabled": cu.enabled,
                "htlc_minimum_msat": cu.htlc_minimum_msat,
                "htlc_maximum_msat": cu.htlc_maximum_msat,
                "fee_base_msat": cu.fee_base_msat,
                "fee_proportional_millionths": cu.fee_proportional_millionths,
                "cltv_expiry_delta": cu.cltv_expiry_delta,
            }),
        )
        .await
        {
            refused += 1;
            log::debug!("req {req}: override {scidd} not written: {e}");
        }
    }
    for node in snap.disabled_nodes {
        if let Err(e) = call(
            rpc,
            "askrene-disable-node",
            json!({"layer": layer, "node": node}),
        )
        .await
        {
            refused += 1;
            log::debug!("req {req}: override disable {node} not written: {e}");
        }
    }
    for scidd in snap.exclusions {
        if let Err(e) = inform_channel(rpc, state, layer, &scidd, 1, Inform::Constrained).await {
            refused += 1;
            log::debug!("req {req}: override exclusion {scidd} not written: {e}");
        }
    }
    if n_policies + n_nodes + n_exclusions > 0 {
        log::debug!(
            "req {req}: overrides written to the request layer: {n_policies} policy, \
             {n_nodes} node, {n_exclusions} exclusion ({refused} refused)"
        );
    }
}

/// Our channels, as listpeerchannels reports them.
struct Local {
    /// Channels a request may name, keyed by scid: CHANNELD_NORMAL.
    usable: HashMap<String, Chan>,
    /// Every channel of ours with a short channel id, in any state,
    /// as (scid, peer_id).  The fence in plan_in_layer covers them
    /// all: a channel awaiting splice lock-in is not usable, but
    /// askrene's auto.localchans still carries it, and unmasked the
    /// solver may leave through it.
    fence: Vec<(String, String)>,
}

async fn local_channels(rpc: &mut ClnRpc) -> Result<Local, Error> {
    let lpc = call(rpc, "listpeerchannels", json!({})).await?;
    let mut usable = HashMap::new();
    let mut fence = Vec::new();
    for ch in lpc["channels"].as_array().into_iter().flatten() {
        let (Some(scid), Some(peer_id)) = (ch["short_channel_id"].as_str(), ch["peer_id"].as_str())
        else {
            continue;
        };
        fence.push((scid.to_owned(), peer_id.to_owned()));
        if ch["state"].as_str() != Some("CHANNELD_NORMAL") {
            continue;
        }
        let private = ch["private"].as_bool().unwrap_or(false);
        let htlcs_out = ch["htlcs"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|h| h["direction"].as_str() == Some("out"))
            .count() as u64;
        usable.insert(
            scid.to_owned(),
            Chan {
                peer_id: peer_id.to_owned(),
                spendable_msat: ch["spendable_msat"].as_u64().unwrap_or(0),
                receivable_msat: ch["receivable_msat"].as_u64().unwrap_or(0),
                total_msat: ch["total_msat"].as_u64().unwrap_or(0),
                remote_update: ch["updates"]["remote"]
                    .as_object()
                    .is_some()
                    .then(|| ch["updates"]["remote"].clone()),
                onion_scid: (private)
                    .then(|| ch["alias"]["remote"].as_str().map(str::to_owned))
                    .flatten(),
                // Without the field the limit is unknown: no cap.
                free_htlc_slots: ch["max_accepted_htlcs"]
                    .as_u64()
                    .map_or(u32::MAX, |max| max.saturating_sub(htlcs_out) as u32),
            },
        );
    }
    Ok(Local { usable, fence })
}

/// What a request's channels can move right now, in the order of
/// its repeat key: the sources' spendable amounts, then the
/// destinations' receivable amounts, each list by scid.  A channel
/// that is not usable reads as None.
pub async fn channel_balances(
    state: &State,
    sources: &[ChanSpec],
    destinations: &[ChanSpec],
) -> Result<Vec<Balance>, Error> {
    let mut rpc = ClnRpc::new(&state.rpc_path)
        .await
        .map_err(|e| anyhow!("connecting to lightningd rpc: {e}"))?;
    let chans = local_channels(&mut rpc).await?.usable;
    let read = |specs: &[ChanSpec], amount: fn(&Chan) -> u64| {
        let mut balances: Vec<Balance> = specs
            .iter()
            .map(|spec| {
                let chan = chans.get(&spec.scid);
                Balance {
                    scid: spec.scid.clone(),
                    msat: chan.map(amount),
                    capacity_msat: chan.map_or(0, |c| c.total_msat),
                }
            })
            .collect();
        balances.sort_by(|a, b| a.scid.cmp(&b.scid));
        balances
    };
    let mut balances = read(sources, |c| c.spendable_msat);
    balances.extend(read(destinations, |c| c.receivable_msat));
    Ok(balances)
}

/// Make sure the persistent constraint layer exists. Returns true when
/// this call CREATED the layer (false when it was already there) —
/// callers use that to drop caches that mirror the old layer's contents.
async fn ensure_persistent_layer(rpc: &mut ClnRpc) -> Result<bool, Error> {
    let layers = call(rpc, "askrene-listlayers", json!({})).await?;
    let exists = layers["layers"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|l| l["layer"].as_str() == Some(PERSISTENT_LAYER));
    if !exists {
        call(
            rpc,
            "askrene-create-layer",
            json!({"layer": PERSISTENT_LAYER, "persistent": true}),
        )
        .await?;
        return Ok(true);
    }
    Ok(false)
}

/// A source's drain direction and the bounds on it: `bound` is what
/// this request may draw through it (the cap under the live
/// spendable), `solver_max` the maximum the solver currently sees
/// for the arc -- auto.localchans' spendable until a lower bound is
/// written into the request layer.
struct SourceBound {
    scidd: String,
    bound: u64,
    solver_max: u64,
}

#[allow(clippy::too_many_arguments)]
async fn plan_in_layer(
    rpc: &mut ClnRpc,
    state: &State,
    split: &str,
    self_id: &str,
    chans: &HashMap<String, Chan>,
    fence: &[(String, String)],
    params: &XRebalanceParams,
    amount_msat: u64,
    maxfee_msat: u64,
) -> Result<PlanResult, Error> {
    apply_overrides(rpc, state, split, params.label.as_deref().unwrap_or("?")).await;

    // Mirror each destination's (peer -> us) direction into us_in,
    // remembering fake scid/dir -> real scid/dir.
    let mut unsplit: HashMap<String, String> = HashMap::new();
    let mut onion_scids: HashMap<String, String> = HashMap::new();
    for (n, dspec) in params.destinations.iter().enumerate() {
        let scid = &dspec.scid;
        let chan = &chans[scid];
        let update = chan.remote_update.as_ref().expect("validated");
        // Local truth bounded by the caller's cap: what the channel
        // can still receive AND this request may deliver into it.
        let receivable_msat = dspec.capped(chan.receivable_msat);
        let real_scidd = format!("{scid}/{}", dir(&chan.peer_id, self_id));
        if let Some(alias) = &chan.onion_scid {
            onion_scids.insert(real_scidd.clone(), alias.clone());
        }
        let mirror_scid = format!("{MIRROR_BLOCK}x{}x0", n + 1);
        let mirror_scidd = format!("{mirror_scid}/{}", dir(&chan.peer_id, FAKE_US_IN));
        call(
            rpc,
            "askrene-create-channel",
            json!({
                "layer": split,
                "source": chan.peer_id,
                "destination": FAKE_US_IN,
                "short_channel_id": mirror_scid,
                "capacity_msat": receivable_msat,
            }),
        )
        .await?;
        // The fragment floor (xrebalance-min-part-msat) rides the
        // mirror's htlc_minimum_msat: every route crosses a mirror,
        // and the amount crossing it is the part's delivered
        // amount, so the solver itself refuses to plan a part
        // delivering less -- its refine stage drops sub-minimum
        // flows and re-solves the remainder over other corridors,
        // no post-pruning needed.
        let htlc_min_msat = update["htlc_minimum_msat"]
            .as_u64()
            .unwrap_or(0)
            .max(state.min_part_msat.load(Ordering::Relaxed));
        call(
            rpc,
            "askrene-update-channel",
            json!({
                "layer": split,
                "short_channel_id_dir": mirror_scidd,
                "enabled": true,
                "htlc_minimum_msat": htlc_min_msat,
                "htlc_maximum_msat": update["htlc_maximum_msat"],
                "fee_base_msat": update["fee_base_msat"],
                "fee_proportional_millionths": update["fee_proportional_millionths"],
                "cltv_expiry_delta": update["cltv_expiry_delta"],
            }),
        )
        .await?;
        // auto.localchans asserts local liquidity as an exact
        // constraint (min = max) on the real direction it covers;
        // carry that onto the mirror, since otherwise the solver
        // applies its uniform prior to the mirror's capacity.  Same
        // cap as localchans (bounded by the peer's htlc maximum).
        let known_msat =
            receivable_msat.min(update["htlc_maximum_msat"].as_u64().unwrap_or(u64::MAX));
        if known_msat > 0 {
            inform_channel(
                rpc,
                state,
                split,
                &mirror_scidd,
                known_msat,
                Inform::Unconstrained,
            )
            .await?;
        }
        inform_channel(
            rpc,
            state,
            split,
            &mirror_scidd,
            known_msat + 1,
            Inform::Constrained,
        )
        .await?;
        unsplit.insert(mirror_scidd, real_scidd);
    }

    // Mask: no flow may enter the real us (all inbound dirs off),
    // and the drain side is pinned to the named sources.  The fence
    // takes every channel of ours whatever its state; sources are
    // validated usable, so their entries are in `chans`.
    let src_caps: HashMap<&str, Option<u64>> = params
        .sources
        .iter()
        .map(|s| (s.scid.as_str(), s.max_msat))
        .collect();
    // Each source's drain direction with what this request may draw
    // through it; the bounds are written per ladder rung below.
    let mut src_bounds: Vec<SourceBound> = Vec::with_capacity(params.sources.len());
    for (scid, peer_id) in fence {
        call(
            rpc,
            "askrene-update-channel",
            json!({
                "layer": split,
                "short_channel_id_dir":
                    format!("{scid}/{}", dir(peer_id, self_id)),
                "enabled": false,
            }),
        )
        .await?;
        let out_scidd = format!("{scid}/{}", dir(self_id, peer_id));
        match src_caps.get(scid.as_str()) {
            None => {
                call(
                    rpc,
                    "askrene-update-channel",
                    json!({
                        "layer": split,
                        "short_channel_id_dir": out_scidd,
                        "enabled": false,
                    }),
                )
                .await?;
            }
            Some(cap) => {
                let spendable = chans[scid].spendable_msat;
                src_bounds.push(SourceBound {
                    scidd: out_scidd,
                    bound: cap.map_or(spendable, |cap| cap.min(spendable)),
                    solver_max: spendable,
                });
            }
        }
    }

    // The descent ladder.  getroutes is all-or-nothing at the asked
    // amount, and when the clamp binds at a bound -- especially the
    // destination side, which carries no fee slack -- the ask sits
    // exactly at the optimistic edge of what the network might
    // carry: one thin corridor fails the whole solve even though
    // most of the amount is movable.  On a no-route failure (205)
    // the solve retries at smaller amounts, probing for what IS
    // movable -- the plan-time face of "partial delivery is the
    // norm".  A ppm budget re-derives per rung (the rate is what
    // the caller fixed); an absolute msat budget stands as given.
    // 206 (a route exists but costs too much) never descends: base
    // fees weigh proportionally MORE at smaller amounts.
    const LADDER: [(u64, u64); 5] = [(1, 1), (3, 4), (1, 2), (1, 4), (1, 8)];
    let mut solved = None;
    let mut rung_amount = amount_msat;
    let mut rung_maxfee = maxfee_msat;
    let mut last_raw = String::new();
    let mut descended = false;
    let mut prev_rung = 0u64;
    for (num, den) in LADDER {
        let rung = amount_msat * num / den;
        if rung == 0 || rung == prev_rung {
            break;
        }
        prev_rung = rung;
        rung_amount = rung;
        rung_maxfee = match (params.maxfee_msat, params.maxfee_ppm) {
            (Some(msat), None) => msat,
            (None, Some(ppm)) => u64::try_from(u128::from(rung) * u128::from(ppm) / 1_000_000)
                .expect("shrunk from a u64"),
            _ => unreachable!("validated by caller"),
        };
        // Each source's bound for this rung: the cap under the live
        // spendable, lowered to leave the rung's flow unit of slack
        // for the per-part extras the solver's refine stage adds
        // (spec.rs, bound_with_unit_slack).  The bound is one extra
        // max constraint on the real drain direction; layers
        // intersect constraints, and the solver resolves the min >
        // max contradiction with auto.localchans' exact spendable
        // assertion by trusting the max ("assume min is wrong",
        // mcf.c).  Only a value under what the solver already sees
        // takes effect, so each rung lowers the previous rung's
        // value or writes nothing.  A cap of 0 excludes the source.
        let mut written = 0usize;
        for sb in &mut src_bounds {
            let target = bound_with_unit_slack(sb.bound.min(sb.solver_max), rung);
            if target >= sb.solver_max {
                continue;
            }
            inform_channel(
                rpc,
                state,
                split,
                &sb.scidd,
                target + 1,
                Inform::Constrained,
            )
            .await?;
            sb.solver_max = target;
            written += 1;
        }
        if let (true, Some(unit)) = (written > 0, flow_unit_msat(rung)) {
            let under_cap: u64 = src_bounds
                .iter()
                .map(|sb| sb.bound.saturating_sub(sb.solver_max))
                .sum();
            log::debug!(
                "req {}: {written} source bound(s) written for the {} msat flow unit, \
                 {} msat under the caps in total",
                params.label.as_deref().unwrap_or("?"),
                crate::eng(unit),
                crate::eng(under_cap),
            );
        }
        let mut getroutes = json!({
            "source": self_id,
            "destination": FAKE_US_IN,
            "amount_msat": rung,
            // auto.sourcefree zeroes fee and delay on channels leaving
            // the source.  We are the source and pay no one on the
            // first hop; without it askrene prices our own fee into
            // every route, and fee_msat, the budget and source ranking
            // carry it.  Split layer LAST: its masks must override
            // auto.localchans.
            "layers": ["auto.localchans", "auto.sourcefree", PERSISTENT_LAYER, split],
            "maxfee_msat": rung_maxfee,
            "final_cltv": state.final_cltv.load(Ordering::Relaxed),
        });
        if let Some(maxparts) = params.maxparts {
            getroutes["maxparts"] = json!(maxparts);
        }
        match call(rpc, "getroutes", getroutes).await {
            Ok(v) => {
                solved = Some(v);
                break;
            }
            Err(e) => {
                last_raw = e.to_string();
                if !last_raw.contains("Error code 205") {
                    break;
                }
                log::debug!(
                    "req {}: no route at {} msat, descending the ladder",
                    params.label.as_deref().unwrap_or("?"),
                    crate::eng(rung),
                );
                descended = true;
            }
        }
    }
    let solved = match solved {
        Some(v) => {
            if rung_amount < amount_msat {
                log::debug!(
                    "req {}: ladder settled at {} msat (clamped ask {})",
                    params.label.as_deref().unwrap_or("?"),
                    crate::eng(rung_amount),
                    crate::eng(amount_msat),
                );
            }
            v
        }
        // Infeasible is a RESULT, not an error: zero moved.  (Real
        // infrastructure failures -- askrene absent, malformed
        // request -- also land here in this first cut; the detail
        // string tells the caller which it was.)
        None => {
            let raw = last_raw;
            // askrene's no-usable-paths diagnostic (205) names the
            // closest unusable path, which here means our own mask
            // layer and mirror scids -- internals this API never
            // otherwise exposes, and nothing a caller can act on.
            // Summarize when the message names the request layer;
            // the raw text goes to the log.
            let detail = if raw.contains(split) {
                log::trace!(
                    "req {}: getroutes: {raw}",
                    params.label.as_deref().unwrap_or("?"),
                );
                let code = raw
                    .split("Error code ")
                    .nth(1)
                    .and_then(|s| s.split(':').next())
                    .map(|c| format!(" (getroutes {c})"))
                    .unwrap_or_default();
                let nor = if descended {
                    ", nor at smaller amounts"
                } else {
                    ""
                };
                format!(
                    "no usable route from the sources to the \
                     destinations at this amount and budget{nor}{code}"
                )
            } else {
                raw
            };
            return Ok(PlanResult {
                effective_amount_msat: amount_msat,
                maxfee_msat,
                delivered_msat: 0,
                fee_msat: 0,
                routes: vec![],
                onion_scids,
                detail: Some(detail),
            });
        }
    };

    // Translate final hops back to real channels: ours is the only
    // mapping in existence, because we allocated the mirror scids.
    let solved_routes = solved["routes"].as_array().cloned().unwrap_or_default();
    let n_solved = solved_routes.len();
    let mut routes = Vec::with_capacity(n_solved);
    let mut delivered: u64 = 0;
    let mut sent: u64 = 0;
    let mut pruned_long: usize = 0;
    // Fee-rate-pruned parts, summarized after the loop: their ppm
    // rates (sorted for min/median/max) and foregone delivery.
    let mut pruned_rate_ppm: Vec<u64> = Vec::new();
    let mut pruned_rate_msat: u64 = 0;
    // askrene's success estimate per planned part, with the part's
    // delivered amount, summarized after the loop.  The estimate
    // assumes no other part shares a channel with it.  The response's
    // own solve-level figure is the chance that every part lands,
    // a multi-part payment's event; parts here settle independently
    // and partial delivery is normal, so it is not reported.
    let mut planned_prob: Vec<(u64, u64)> = Vec::new();
    // Parts dropped under the probability floor, summarized after
    // the loop like the fee-rate prune.
    // The floor is set in whole percent; askrene's estimates are ppm.
    let min_probability_ppm = params
        .min_probability_percent
        .unwrap_or_else(|| state.min_probability_percent.load(Ordering::Relaxed))
        * 10_000;
    let mut pruned_prob_ppm: Vec<u64> = Vec::new();
    let mut pruned_prob_msat: u64 = 0;
    // Parts dropped for want of an HTLC slot on their first hop,
    // counted per channel for the summary line.
    let mut slots = HtlcSlots(
        chans
            .iter()
            .map(|(scid, chan)| (scid.clone(), chan.free_htlc_slots))
            .collect(),
    );
    let mut pruned_slot: HashMap<String, usize> = HashMap::new();
    let mut pruned_slot_msat: u64 = 0;
    for mut route in solved_routes {
        normalize_hops(&mut route);
        let path = route["path"]
            .as_array_mut()
            .ok_or_else(|| anyhow!("getroutes: route without path"))?;
        if !part_within_length(path.len()) {
            log::debug!(
                "req {}: pruning part over the hop cap: {} hops > {} max \
                 (CLN sphinx crash mitigation)",
                params.label.as_deref().unwrap_or("?"),
                path.len(),
                MAX_SAFE_HOPS,
            );
            pruned_long += 1;
            continue;
        }
        let first = path.first().ok_or_else(|| anyhow!("empty path"))?;
        let route_sent = first["amount_in_msat"].as_u64().unwrap_or(0);
        let first_scid = scid_of(first["short_channel_id_dir"].as_str().unwrap_or_default());
        let last = path.last_mut().ok_or_else(|| anyhow!("empty path"))?;
        if last["node_id_out"].as_str() != Some(FAKE_US_IN) {
            return Err(anyhow!("getroutes: route does not end at the split node"));
        }
        let fake_scidd = last["short_channel_id_dir"]
            .as_str()
            .ok_or_else(|| anyhow!("final hop without scid"))?;
        let real_scidd = unsplit
            .get(fake_scidd)
            .ok_or_else(|| anyhow!("final hop over unknown mirror {fake_scidd}"))?;
        last["short_channel_id_dir"] = json!(real_scidd);
        last["node_id_out"] = json!(self_id);
        let route_delivered = last["amount_out_msat"].as_u64().unwrap_or(0);
        let route_fee = route_sent.saturating_sub(route_delivered);
        // The quote budget is aggregate, but parts settle
        // independently: if the cheap parts fail and an expensive
        // one completes, the delivered total is priced over the
        // caller's rate.  Each part must honor the rate on its own.
        if !part_within_rate(route_fee, route_delivered, rung_maxfee, rung_amount) {
            // Per-part detail at trace; the loop exit logs one
            // summary line (an MCF solve can shed dozens of parts,
            // mostly quantization slivers priced absurdly by base
            // fees, and one line per sliver buries the log).
            log::trace!(
                "req {}: pruning part over the fee rate cap: {} msat on \
                 {} msat delivered (budget {} msat on {} msat) ({:>6} ppm)",
                params.label.as_deref().unwrap_or("?"),
                crate::eng(route_fee),
                crate::eng(route_delivered),
                crate::eng(rung_maxfee),
                crate::eng(rung_amount),
                crate::eng(fee_ppm(route_fee, route_delivered).unwrap_or(0)),
            );
            pruned_rate_ppm.push(fee_ppm(route_fee, route_delivered).unwrap_or(0));
            pruned_rate_msat = pruned_rate_msat.saturating_add(route_delivered);
            continue;
        }
        // A part below the floor is not sent.  Nothing is written to
        // the layer for it, so the solver may propose the same route
        // again next round; it is dropped again, and a round left
        // with no parts ends the request as when no route is found.
        let probability_ppm = route["probability_ppm"].as_u64();
        if !part_within_probability(probability_ppm, min_probability_ppm) {
            log::trace!(
                "req {}: pruning part under the probability floor: {} msat \
                 delivered, {:>5}% success probability (floor {}%)",
                params.label.as_deref().unwrap_or("?"),
                crate::eng(route_delivered),
                crate::percent(probability_ppm.unwrap_or(0)),
                crate::percent(min_probability_ppm),
            );
            pruned_prob_ppm.push(probability_ppm.unwrap_or(0));
            pruned_prob_msat = pruned_prob_msat.saturating_add(route_delivered);
            continue;
        }
        // The first hop is one of our channels, and channeld refuses
        // an add past its free HTLC slots before the part leaves.
        // askrene has no slot model, so a many-part solve can put
        // more parts on one channel than it has slots; the parts
        // past them are dropped for the round, in plan order.
        // Nothing is recorded, and the next round counts again.
        if !slots.take(&first_scid) {
            log::trace!(
                "req {}: pruning part without a free HTLC slot on {}: {} msat \
                 delivered",
                params.label.as_deref().unwrap_or("?"),
                first_scid,
                crate::eng(route_delivered),
            );
            *pruned_slot.entry(first_scid).or_insert(0) += 1;
            pruned_slot_msat = pruned_slot_msat.saturating_add(route_delivered);
            continue;
        }
        if let Some(prob) = probability_ppm {
            log::trace!(
                "req {}: planned part: {} msat delivered ({:>6} ppm), \
                 {:>5}% success probability",
                params.label.as_deref().unwrap_or("?"),
                crate::eng(route_delivered),
                crate::eng(fee_ppm(route_fee, route_delivered).unwrap_or(0)),
                crate::percent(prob),
            );
            planned_prob.push((prob, route_delivered));
        }
        sent += route_sent;
        delivered += route_delivered;
        routes.push(route);
    }
    if !planned_prob.is_empty() {
        // Amount-weighted mean of the per-part estimates: the share
        // of the planned amount expected to deliver this round.
        let weighted: u128 = planned_prob
            .iter()
            .map(|(prob, msat)| u128::from(*prob) * u128::from(*msat))
            .sum();
        let total: u128 = planned_prob.iter().map(|(_, msat)| u128::from(*msat)).sum();
        let expected_ppm = (weighted / total.max(1)) as u64;
        let mut ppm: Vec<u64> = planned_prob.iter().map(|(prob, _)| *prob).collect();
        ppm.sort_unstable();
        log::debug!(
            "req {}: planned {} part(s), success probability {}/{}/{}% \
             min/median/max per part, expected delivery {}% of the planned amount",
            params.label.as_deref().unwrap_or("?"),
            ppm.len(),
            crate::percent(ppm[0]),
            crate::percent(ppm[(ppm.len() - 1) / 2]),
            crate::percent(ppm[ppm.len() - 1]),
            crate::percent(expected_ppm),
        );
    }
    if !pruned_rate_ppm.is_empty() {
        pruned_rate_ppm.sort_unstable();
        log::debug!(
            "req {}: pruned {} part(s) over the fee rate cap ({} msat \
             foregone): {}/{}/{} ppm min/median/max vs {} ppm budget",
            params.label.as_deref().unwrap_or("?"),
            pruned_rate_ppm.len(),
            crate::eng(pruned_rate_msat),
            crate::eng(pruned_rate_ppm[0]),
            crate::eng(pruned_rate_ppm[(pruned_rate_ppm.len() - 1) / 2]),
            crate::eng(pruned_rate_ppm[pruned_rate_ppm.len() - 1]),
            crate::eng(fee_ppm(rung_maxfee, rung_amount).unwrap_or(0)),
        );
    }
    if !pruned_prob_ppm.is_empty() {
        pruned_prob_ppm.sort_unstable();
        log::debug!(
            "req {}: pruned {} part(s) under the probability floor ({} msat \
             foregone): {}/{}/{}% min/median/max vs {}% floor",
            params.label.as_deref().unwrap_or("?"),
            pruned_prob_ppm.len(),
            crate::eng(pruned_prob_msat),
            crate::percent(pruned_prob_ppm[0]),
            crate::percent(pruned_prob_ppm[(pruned_prob_ppm.len() - 1) / 2]),
            crate::percent(pruned_prob_ppm[pruned_prob_ppm.len() - 1]),
            crate::percent(min_probability_ppm),
        );
    }
    if !pruned_slot.is_empty() {
        let mut per_chan: Vec<String> = pruned_slot
            .iter()
            .map(|(scid, n)| {
                format!(
                    "{n} on {scid} ({} free)",
                    chans.get(scid).map_or(0, |chan| chan.free_htlc_slots)
                )
            })
            .collect();
        per_chan.sort();
        log::debug!(
            "req {}: pruned {} part(s) without a free HTLC slot on their first \
             hop ({} msat foregone): {}",
            params.label.as_deref().unwrap_or("?"),
            pruned_slot.values().sum::<usize>(),
            crate::eng(pruned_slot_msat),
            per_chan.join(", "),
        );
    }
    let fee = sent.saturating_sub(delivered);
    // Defensive: the budget is enforced at the quote by getroutes,
    // per part above, and re-checked here post-route.
    if fee > rung_maxfee {
        return Err(anyhow!(
            "planned fee {fee}msat exceeds budget {rung_maxfee}msat"
        ));
    }
    let detail = if routes.is_empty() && n_solved > 0 {
        Some(all_pruned_detail(
            n_solved,
            pruned_long,
            pruned_rate_ppm.len(),
            pruned_prob_ppm.len(),
            pruned_slot.values().sum(),
        ))
    } else {
        None
    };

    Ok(PlanResult {
        effective_amount_msat: rung_amount,
        maxfee_msat: rung_maxfee,
        delivered_msat: delivered,
        fee_msat: fee,
        routes,
        onion_scids,
        detail,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        all_pruned_detail, fee_ppm, inform_request, normalize_hops, part_within_length,
        part_within_probability, part_within_rate, retries_liquidity_failures,
        retry_tolerance_msat, route_path, HtlcSlots, Inform,
    };
    use serde_json::{json, Value};
    use std::collections::HashMap;

    // The older command takes the fact as the plugin states it.
    #[test]
    fn inform_request_older_command() {
        assert_eq!(
            inform_request(false, "l", "1x2x3/0", 5_001, Inform::Constrained),
            (
                "askrene-inform-channel",
                json!({
                    "layer": "l",
                    "short_channel_id_dir": "1x2x3/0",
                    "amount_msat": 5_001,
                    "inform": "constrained",
                }),
            )
        );
        assert_eq!(
            inform_request(false, "l", "1x2x3/0", 5_000, Inform::Unconstrained).1["inform"],
            "unconstrained"
        );
    }

    // The newer command takes the bound: an amount that could not
    // pass bounds the direction one msat lower, and an exclusion
    // (constrained at 1msat) bounds it at zero.
    #[test]
    fn inform_request_newer_command() {
        assert_eq!(
            inform_request(true, "l", "1x2x3/0", 5_001, Inform::Constrained),
            (
                "askrene-constrain-channel",
                json!({
                    "layer": "l",
                    "short_channel_id_dir": "1x2x3/0",
                    "amount_msat": 5_000,
                    "upper": true,
                }),
            )
        );
        let exclusion = inform_request(true, "l", "1x2x3/0", 1, Inform::Constrained).1;
        assert_eq!(exclusion["amount_msat"], 0);
        assert_eq!(exclusion["upper"], true);
        let carried = inform_request(true, "l", "1x2x3/0", 5_000, Inform::Unconstrained).1;
        assert_eq!(carried["amount_msat"], 5_000);
        assert_eq!(carried["upper"], false);
    }

    // 230_502msat on 50_000_000msat = 4610.04ppm, truncated.
    #[test]
    fn fee_ppm_truncates() {
        assert_eq!(fee_ppm(230_502, 50_000_000), Some(4610));
    }

    #[test]
    fn fee_ppm_none_until_delivery() {
        assert_eq!(fee_ppm(0, 0), None);
    }

    // Budget 100msat on 1_000_000msat = 100ppm; a part delivering
    // 100_000msat may charge at most 10msat.
    #[test]
    fn at_the_rate_is_within() {
        assert!(part_within_rate(10, 100_000, 100, 1_000_000));
    }

    #[test]
    fn over_the_rate_is_pruned() {
        assert!(!part_within_rate(11, 100_000, 100, 1_000_000));
    }

    #[test]
    fn zero_fee_is_within() {
        assert!(part_within_rate(0, 100_000, 0, 1_000_000));
    }

    // The default floor of 0 disables the prune: no estimate is
    // below it, a zero estimate included.
    #[test]
    fn zero_floor_admits_every_part() {
        assert!(part_within_probability(Some(0), 0));
        assert!(part_within_probability(Some(1_000_000), 0));
    }

    #[test]
    fn at_the_probability_floor_is_within() {
        assert!(part_within_probability(Some(500_000), 500_000));
    }

    #[test]
    fn under_the_probability_floor_is_pruned() {
        assert!(!part_within_probability(Some(499_999), 500_000));
    }

    #[test]
    fn a_route_without_an_estimate_is_kept() {
        assert!(part_within_probability(None, 1_000_000));
    }

    #[test]
    fn all_pruned_detail_names_a_single_reason() {
        assert_eq!(
            all_pruned_detail(3, 0, 3, 0, 0),
            "all 3 planned parts exceeded the fee rate cap"
        );
        assert_eq!(
            all_pruned_detail(2, 0, 0, 2, 0),
            "all 2 planned parts were under the probability floor"
        );
        assert_eq!(
            all_pruned_detail(4, 0, 0, 0, 4),
            "all 4 planned parts had no free HTLC slot on their first hop"
        );
    }

    #[test]
    fn all_pruned_detail_counts_mixed_reasons() {
        assert_eq!(
            all_pruned_detail(6, 1, 2, 3, 0),
            "all 6 planned parts pruned: 1 over 20 hops, 2 over the fee \
             rate cap, 3 under the probability floor"
        );
        assert_eq!(
            all_pruned_detail(4, 0, 1, 3, 0),
            "all 4 planned parts pruned: 1 over the fee rate cap, 3 under \
             the probability floor"
        );
        assert_eq!(
            all_pruned_detail(5, 0, 2, 0, 3),
            "all 5 planned parts pruned: 2 over the fee rate cap, 3 without \
             a free HTLC slot on their first hop"
        );
    }

    // One slot per part: a channel admits its free count and refuses
    // the rest; a channel not in the ledger is not limited.
    #[test]
    fn slots_admit_the_free_count_then_refuse() {
        let mut slots = HtlcSlots(HashMap::from([("1x1x1".to_owned(), 2)]));
        assert!(slots.take("1x1x1"));
        assert!(slots.take("1x1x1"));
        assert!(!slots.take("1x1x1"));
        assert!(slots.take("9x9x9"));
    }

    #[test]
    fn a_channel_with_no_free_slot_admits_nothing() {
        let mut slots = HtlcSlots(HashMap::from([("1x1x1".to_owned(), 0)]));
        assert!(!slots.take("1x1x1"));
    }

    fn route(hops: &[&str], delivered_msat: u64) -> Value {
        let path: Vec<Value> = hops
            .iter()
            .map(|scidd| json!({"short_channel_id_dir": scidd, "amount_out_msat": delivered_msat}))
            .collect();
        json!({"path": path})
    }

    fn failed(entries: &[(&[&str], u64)]) -> HashMap<Vec<String>, u64> {
        entries
            .iter()
            .map(|(hops, msat)| (hops.iter().map(|s| s.to_string()).collect(), *msat))
            .collect()
    }

    const A: &[&str] = &["1x1x1/0", "2x2x2/1", "3x3x3/0"];
    const B: &[&str] = &["1x1x1/0", "4x4x4/1", "3x3x3/0"];

    #[test]
    fn route_path_is_the_hop_sequence() {
        assert_eq!(route_path(&route(A, 5)), A.to_vec());
        assert!(route_path(&json!({})).is_empty());
    }

    // The msat shave: the same path one msat under the failed
    // amount is a retry; so is the failed amount itself.
    #[test]
    fn a_msat_under_the_failure_is_a_retry() {
        let tried = failed(&[(A, 200_000_000)]);
        assert!(retries_liquidity_failures(
            &[route(A, 199_999_999)],
            &tried,
            1
        ));
        assert!(retries_liquidity_failures(
            &[route(A, 200_000_000)],
            &tried,
            1
        ));
    }

    // More than a fragment below the failure is a real step.
    #[test]
    fn more_than_a_fragment_below_the_failure_is_not_a_retry() {
        let tried = failed(&[(A, 200_000_000)]);
        assert!(retries_liquidity_failures(
            &[route(A, 199_000_000)],
            &tried,
            1_000_000
        ));
        assert!(!retries_liquidity_failures(
            &[route(A, 198_999_999)],
            &tried,
            1_000_000
        ));
    }

    // The tolerance is a fragment until two flow units exceed it.
    #[test]
    fn retry_tolerance_is_the_larger_of_a_fragment_and_two_flow_units() {
        // At the single-path threshold nothing is quantized.
        assert_eq!(retry_tolerance_msat(10_000, 1_000_000), 10_000);
        assert_eq!(retry_tolerance_msat(10_000, 200_000_000), 400_000);
        assert_eq!(retry_tolerance_msat(1_000_000, 400_000_000), 1_000_000);
        assert_eq!(retry_tolerance_msat(1_000_000, 2_395_694_000), 4_791_388);
    }

    // The unit shave: the same path one flow unit under the failed
    // amount is a retry at the tolerance of that solve.
    #[test]
    fn a_flow_unit_under_the_failure_is_a_retry() {
        let tried = failed(&[(A, 139_800_000)]);
        let tolerance = retry_tolerance_msat(10_000, 200_000_000);
        assert!(retries_liquidity_failures(
            &[route(A, 139_600_000)],
            &tried,
            tolerance
        ));
        assert!(!retries_liquidity_failures(
            &[route(A, 139_399_999)],
            &tried,
            tolerance
        ));
    }

    // One untried path in the plan makes the round worth sending.
    #[test]
    fn an_untried_path_is_not_a_retry() {
        let tried = failed(&[(A, 200_000_000)]);
        assert!(!retries_liquidity_failures(
            &[route(B, 199_999_999)],
            &tried,
            1
        ));
        assert!(!retries_liquidity_failures(
            &[route(A, 199_999_999), route(B, 1)],
            &tried,
            1
        ));
        assert!(retries_liquidity_failures(
            &[route(A, 199_999_999), route(B, 49_999_999)],
            &failed(&[(A, 200_000_000), (B, 50_000_000)]),
            1
        ));
    }

    #[test]
    fn nothing_planned_or_nothing_failed_is_not_a_retry() {
        assert!(!retries_liquidity_failures(&[], &failed(&[(A, 1)]), 1));
        assert!(!retries_liquidity_failures(
            &[route(A, 1)],
            &HashMap::new(),
            1
        ));
    }

    #[test]
    fn fee_without_delivery_is_pruned() {
        assert!(!part_within_rate(1, 0, 100, 1_000_000));
    }

    #[test]
    fn at_the_hop_cap_is_within() {
        assert!(part_within_length(20));
    }

    // 25 hops crashed lightningd on 2026-07-24; anything over the
    // cap must be pruned, never sent.
    #[test]
    fn overlong_route_is_pruned() {
        assert!(!part_within_length(21));
    }

    #[test]
    fn no_overflow_at_extremes() {
        assert!(part_within_rate(u64::MAX, u64::MAX, u64::MAX, u64::MAX));
        assert!(!part_within_rate(u64::MAX, 1, 1, u64::MAX));
    }

    // A stock v26.04 route: hops carry only the deprecated trio.
    // Two hops, 1000msat fee at the first, 500 at the second.
    fn v2604_route() -> serde_json::Value {
        json!({
            "probability_ppm": 900_000,
            "amount_msat": 100_000,
            "final_cltv": 18,
            "path": [
                {
                    "short_channel_id_dir": "100x1x0/1",
                    "next_node_id": "02bb",
                    "amount_msat": 101_500,
                    "delay": 60,
                },
                {
                    "short_channel_id_dir": "200x1x0/0",
                    "next_node_id": "02cc",
                    "amount_msat": 100_500,
                    "delay": 40,
                },
            ],
        })
    }

    fn has_trio(hop: &serde_json::Value) -> bool {
        ["next_node_id", "amount_msat", "delay"]
            .iter()
            .any(|k| hop.get(k).is_some())
    }

    #[test]
    fn v2604_hops_gain_the_in_out_fields() {
        let mut route = v2604_route();
        normalize_hops(&mut route);
        let path = route["path"].as_array().unwrap();
        // Hop 0: in = its own trio, out = hop 1's in-values.
        assert_eq!(path[0]["node_id_out"], json!("02bb"));
        assert_eq!(path[0]["amount_in_msat"], json!(101_500));
        assert_eq!(path[0]["cltv_in"], json!(60));
        assert_eq!(path[0]["amount_out_msat"], json!(100_500));
        assert_eq!(path[0]["cltv_out"], json!(40));
        // Hop 1 (final): out = the route's delivered amount / final_cltv.
        assert_eq!(path[1]["node_id_out"], json!("02cc"));
        assert_eq!(path[1]["amount_in_msat"], json!(100_500));
        assert_eq!(path[1]["cltv_in"], json!(40));
        assert_eq!(path[1]["amount_out_msat"], json!(100_000));
        assert_eq!(path[1]["cltv_out"], json!(18));
        // The trio is gone from both hops.
        assert!(!has_trio(&path[0]));
        assert!(!has_trio(&path[1]));
        // The route-level fields are not touched.
        assert_eq!(route["amount_msat"], json!(100_000));
        assert_eq!(route["final_cltv"], json!(18));
    }

    // v26.06 under allow-deprecated-apis=false: new fields only.
    #[test]
    fn v2606_hops_without_the_trio_are_left_alone() {
        let mut route = json!({
            "amount_msat": 100_000,
            "final_cltv": 18,
            "path": [{
                "short_channel_id_dir": "100x1x0/1",
                "node_id_in": "02aa",
                "node_id_out": "02bb",
                "amount_in_msat": 101_500,
                "amount_out_msat": 100_000,
                "cltv_in": 58,
                "cltv_out": 18,
            }],
        });
        let before = route.clone();
        normalize_hops(&mut route);
        assert_eq!(route, before);
    }

    // v26.06 with deprecated fields still emitted (or a v26.04
    // backport build): the new fields win and the trio is dropped.
    // Values that disagree with the trio prove nothing was derived.
    #[test]
    fn v2606_hops_keep_their_fields_and_lose_the_trio() {
        let mut route = json!({
            "amount_msat": 100_000,
            "final_cltv": 18,
            "path": [{
                "short_channel_id_dir": "100x1x0/1",
                "next_node_id": "02bb",
                "amount_msat": 101_500,
                "delay": 60,
                "node_id_out": "02ff",
                "amount_in_msat": 1,
                "amount_out_msat": 2,
                "cltv_in": 3,
                "cltv_out": 4,
            }],
        });
        normalize_hops(&mut route);
        let hop = &route["path"][0];
        assert_eq!(hop["node_id_out"], json!("02ff"));
        assert_eq!(hop["amount_in_msat"], json!(1));
        assert_eq!(hop["amount_out_msat"], json!(2));
        assert_eq!(hop["cltv_in"], json!(3));
        assert_eq!(hop["cltv_out"], json!(4));
        assert!(!has_trio(hop));
    }

    #[test]
    fn single_hop_takes_the_route_level_out_values() {
        let mut route = json!({
            "amount_msat": 100_000,
            "final_cltv": 18,
            "path": [{
                "short_channel_id_dir": "100x1x0/1",
                "next_node_id": "02bb",
                "amount_msat": 100_500,
                "delay": 58,
            }],
        });
        normalize_hops(&mut route);
        let hop = &route["path"][0];
        assert_eq!(hop["node_id_out"], json!("02bb"));
        assert_eq!(hop["amount_in_msat"], json!(100_500));
        assert_eq!(hop["amount_out_msat"], json!(100_000));
        assert_eq!(hop["cltv_in"], json!(58));
        assert_eq!(hop["cltv_out"], json!(18));
        assert!(!has_trio(hop));
    }
}

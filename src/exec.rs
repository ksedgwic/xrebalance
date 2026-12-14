//! Execution: turn planned routes into settled self-payment parts.
//!
//! The parts of one request are NOT an MPP set: each part is an
//! independent single payment with its OWN preimage, payment_hash,
//! and payment_secret, claimed on arrival by the htlc_accepted hook
//! (main.rs).  Sharing one hash across concurrently in-flight parts
//! would be a theft hazard: settling one part reveals its preimage
//! to every node on its path, and a node sitting on a second,
//! still-in-flight part's path could settle that part's incoming
//! HTLC without forwarding it.  Per-part preimages close the window
//! entirely -- a settled part's preimage is useless against the
//! others -- and intermediates cannot even correlate the parts as
//! one transfer.  MPP-set atomicity exists to protect a recipient
//! who must get all-or-nothing; we are the recipient, and partial
//! delivery is the semantic.
//!
//! The result channel is the xrebalance_part notification: one event
//! per part reaching a terminal state, ALWAYS emitted -- whether the
//! part resolved inside the RPC's snapshot window or long after (a
//! background watcher follows every part past the response).  The
//! RPC response is a snapshot: the plan, each part's payment_hash
//! (its handle), and whatever already resolved.  The caller's label
//! correlates the parts of one request; pollers can follow the
//! per-part hashes via waitsendpay/listsendpays.

use anyhow::{anyhow, Error};
use cln_plugin::Plugin;
use cln_rpc::ClnRpc;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use crate::onion_error::{
    classify_fee_insufficient, failcode_name, parse_chan_update, ChanUpdate, FeeFault,
};
use crate::plan::{fee_ppm, inform_channel, Inform, PlanResult, PERSISTENT_LAYER};
use crate::{eng, percent, Claim, State, XRebalanceParams, TOPIC_PART};

/// waitsendpay's "Timed out" code: the HTLC is still in flight.
const WAITSENDPAY_TIMEOUT: i32 = 200;

/// BOLT 4 temporary_channel_failure (UPDATE|7): a liquidity
/// failure; feedback goes to the persistent layer as a capacity
/// constraint.
const WIRE_TEMPORARY_CHANNEL_FAILURE: u64 = 0x1007;

/// BOLT 4 fee_insufficient (UPDATE|12): attributed to the incoming
/// channel's inbound fee, a stale outgoing policy, or -- when the
/// forwarder blanked the update -- neither side reliably
/// (onion_error.rs).
const WIRE_FEE_INSUFFICIENT: u64 = 0x100c;

/// Failcodes whose embedded channel_update names the outgoing
/// channel's actual policy: amount_below_minimum (UPDATE|11),
/// incorrect_cltv_expiry (UPDATE|13), expiry_too_soon (UPDATE|14),
/// channel_disabled (UPDATE|20).  Each becomes a stored policy
/// override (overrides.rs).
const WIRE_POLICY_CARRYING: [u64; 4] = [0x100b, 0x100d, 0x100e, 0x1014];

/// BOLT 4 expiry_too_far (21): the forwarder refuses an HTLC whose
/// expiry lies further ahead than its own locktime limit.  The
/// limit is the forwarder's policy and is not gossiped, so the
/// direction is excluded in the override store for one
/// override-age; the next plan routes around it.
const WIRE_EXPIRY_TOO_FAR: u64 = 0x15;

/// BOLT 4 unknown_next_peer (PERM|10): the forwarder has no usable
/// next channel -- closed but still gossiped, or the peer is
/// offline.  The direction is excluded in the PERSISTENT layer
/// (constrained at 1msat, aging on the constraint clock), unlike
/// the policy-ish exclusions in the override store: a gone channel
/// is not a gossip hiccup, so the longer expiry fits.
const WIRE_UNKNOWN_NEXT_PEER: u64 = 0x400a;

/// BOLT 4 NODE bit: the failure concerns the forwarder itself, not
/// a channel.
const NODE_BIT: u64 = 0x2000;

/// Claim-table entries older than this are pruned (a part cannot
/// outlive its HTLC by this much).
const CLAIM_MAX_AGE_SECS: u64 = 24 * 60 * 60;

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before epoch")
        .as_secs()
}

/// Drop a part's claim once it can no longer arrive (terminal
/// failure; the HTLC has fully unwound).  Successful parts consume
/// their claim in the htlc_accepted hook instead.
fn drop_claim(state: &State, payment_hash: &str) {
    state
        .claims
        .lock()
        .expect("claims lock")
        .remove(payment_hash);
}

/// Convert one translated getroutes hop into sendpay's hop format.
/// `onion_scids` substitutes the peer-assigned alias for channels
/// whose real scid the forwarding peer refuses (unannounced
/// channels, option_scid_alias) -- bookkeeping keeps the real scid,
/// only the onion sees the alias.
fn hop_to_sendpay(
    hop: &Value,
    onion_scids: &std::collections::HashMap<String, String>,
) -> Result<Value, Error> {
    let scidd = hop["short_channel_id_dir"]
        .as_str()
        .ok_or_else(|| anyhow!("hop without short_channel_id_dir"))?;
    let (scid, dir) = scidd
        .split_once('/')
        .ok_or_else(|| anyhow!("malformed scidd {scidd}"))?;
    let onion_scid = onion_scids.get(scidd).map(String::as_str).unwrap_or(scid);
    Ok(json!({
        "id": hop["node_id_out"],
        "channel": onion_scid,
        "direction": dir.parse::<u32>()?,
        "amount_msat": hop["amount_out_msat"],
        "delay": hop["cltv_out"],
        "style": "tlv",
    }))
}

/// One hop of a part's route, kept for outcome feedback.
#[derive(Clone)]
struct PartHop {
    /// Real-channel scidd (post-translation for the final hop).
    scidd: String,
    /// The scid actually named in the onion (alias for unannounced
    /// channels) -- what erring_channel reports for this hop.
    onion_scid: String,
    /// The HTLC amount crossing this channel.
    amount_msat: u64,
    /// Our own channel (first hop out, return hop home): local
    /// truth belongs to auto.localchans, never the learned layer.
    ours: bool,
}

#[derive(Clone)]
struct Part {
    /// 1-based ordinal within this request (presentation only; at
    /// the sendpay level every part is a standalone payment).
    part_index: u64,
    /// How many parts this request planned, for "part 2/5" lines.
    parts_total: u64,
    /// This part's own payment hash -- its durable handle.
    payment_hash: String,
    first_hop: String,
    /// Real return channel (post-translation), never the alias.
    return_hop: String,
    /// Planned amounts: an HTLC settles at exactly its route's
    /// amounts, so these are authoritative once a part completes.
    planned_msat: u64,
    planned_sent_msat: u64,
    /// The route's hops, for writing outcome feedback.
    hops: Vec<PartHop>,
    /// askrene's success estimate for the route at plan time, kept
    /// so the outcome can be joined to it.
    probability_ppm: Option<u64>,
    status: &'static str,
    detail: Option<String>,
    /// Failure geometry, set at terminal state: how many hops of
    /// the route went uncrossed (0 = delivered; the erring hop
    /// counts itself), which channel refused, and the wire code.
    hops_short: Option<u64>,
    failcode: Option<u64>,
    erring_scidd: Option<String>,
}

impl Part {
    fn delivered_msat(&self) -> u64 {
        if self.status == "complete" {
            self.planned_msat
        } else {
            0
        }
    }
    fn fee_msat(&self) -> u64 {
        if self.status == "complete" {
            self.planned_sent_msat.saturating_sub(self.planned_msat)
        } else {
            0
        }
    }
    /// Record failure geometry from waitsendpay error data.
    fn note_failure(&mut self, data: &Value) {
        self.failcode = data["failcode"].as_u64();
        if let Some(i) = erring_hop_index(self, data) {
            self.hops_short = Some((self.hops.len() - i) as u64);
            self.erring_scidd = Some(self.hops[i].scidd.clone());
        }
    }
    fn json(&self) -> Value {
        json!({
            "part_index": self.part_index,
            "payment_hash": self.payment_hash,
            "status": self.status,
            "first_hop": self.first_hop,
            "return_hop": self.return_hop,
            "planned_msat": self.planned_msat,
            "delivered_msat": self.delivered_msat(),
            "sent_msat": self.planned_sent_msat,
            "fee_msat": self.fee_msat(),
            "probability_ppm": self.probability_ppm,
            "hops_short": self.hops_short,
            "failcode": self.failcode,
            "erring_scidd": self.erring_scidd,
            "detail": self.detail,
        })
    }
}

/// Locate a failure's erring hop in a part's route.  erring_channel
/// reports the scid we named in the onion, so match aliases too;
/// the direction is node-id derived and thus identical for alias
/// and real scid.
fn erring_hop_index(part: &Part, data: &Value) -> Option<usize> {
    let (Some(chan), Some(dir)) = (
        data["erring_channel"].as_str(),
        data["erring_direction"].as_u64(),
    ) else {
        return None;
    };
    let erring_scidd = format!("{chan}/{dir}");
    part.hops
        .iter()
        .position(|h| h.scidd == erring_scidd || format!("{}/{dir}", h.onion_scid) == erring_scidd)
}

/// Count one feedback write toward the request loop's stall check
/// and the response's more_to_explore_now (main.rs): a round that
/// moves nothing and bumps nothing would replan identically.
fn note_feedback(state: &State) {
    state.feedback_writes.fetch_add(1, Ordering::Relaxed);
}

/// One best-effort inform-channel write into the persistent layer,
/// coalesced: a bound already accepted this bucket and not tightened
/// by this observation is dropped (coalesce.rs).
async fn inform(state: &State, rpc: &mut ClnRpc, scidd: &str, amount_msat: u64, kind: Inform) {
    let key = format!("{scidd}|{}", kind.as_str());
    let is_lower_bound = kind != Inform::Constrained;
    let Some(bucket) = state.coalescer.lock().expect("coalescer lock").check(
        &key,
        now_secs(),
        amount_msat,
        is_lower_bound,
    ) else {
        return;
    };
    match inform_channel(rpc, state, PERSISTENT_LAYER, scidd, amount_msat, kind).await {
        Ok(_) => {
            state
                .coalescer
                .lock()
                .expect("coalescer lock")
                .record(&key, bucket, amount_msat);
            note_feedback(state);
        }
        Err(e) => log::trace!("inform {} {scidd}: {e}", kind.as_str()),
    }
}

/// Write a terminal part's outcome back so the next request's solve
/// knows what this one learned: liquidity facts (constrained /
/// unconstrained at an amount) go to the persistent layer on the
/// constraint clock; policy-ish facts (refreshes, node disables,
/// exclusions) go to the in-memory override store on the shorter
/// override clock.
///
/// Success: every NETWORK hop demonstrably carried its amount --
/// inform unconstrained.  Our own channels are excluded (first hop
/// out and return hop home; auto.localchans owns local truth).
///
/// Liquidity failure (temporary_channel_failure at hop N): the
/// erring channel could not pass its amount -- inform constrained --
/// and every network hop BEFORE it demonstrably forwarded -- inform
/// unconstrained.
///
/// Fee failure (fee_insufficient at hop N): attribute the shortfall
/// to one side of the erring node (apply_fee_insufficient).  The
/// unconstrained sweep stops one hop short here: the incoming hop
/// may itself be excluded, and one part must not claim both
/// "carried fine" and "excluded" about the same hop.
///
/// Policy-carrying failures: store the embedded update as an
/// override for future request layers, or exclude the direction
/// when the forwarder blanked the update (apply_policy_refresh).
///
/// Locktime failures (expiry_too_far at hop N): the forwarder's
/// limit, not gossiped; exclude the direction for an override-age
/// (the hops before it forwarded, so they are informed
/// unconstrained as for a liquidity failure).
///
/// Node-level failures: disable the forwarder for a while -- but
/// never our own node, which in a circular rebalance is also the
/// destination; disabling self would take every channel we have out
/// of consideration.
///
/// Other failure classes teach us nothing usable.
async fn apply_feedback(state: &State, part: &Part, fail_data: Option<&Value>) {
    let mut rpc = match ClnRpc::new(&state.rpc_path).await {
        Ok(rpc) => rpc,
        Err(e) => {
            log::warn!("feedback rpc connect: {e}");
            return;
        }
    };
    match fail_data {
        None => {
            for hop in part.hops.iter().filter(|h| !h.ours) {
                inform(
                    state,
                    &mut rpc,
                    &hop.scidd,
                    hop.amount_msat,
                    Inform::Unconstrained,
                )
                .await;
            }
        }
        Some(data) => {
            let Some(failcode) = data["failcode"].as_u64() else {
                return;
            };
            let fee_insufficient = failcode == WIRE_FEE_INSUFFICIENT;
            let policy_carrying = WIRE_POLICY_CARRYING.contains(&failcode);
            let node_failure = failcode & NODE_BIT != 0;
            let dead_next = failcode == WIRE_UNKNOWN_NEXT_PEER;
            let expiry_too_far = failcode == WIRE_EXPIRY_TOO_FAR;
            if failcode != WIRE_TEMPORARY_CHANNEL_FAILURE
                && !fee_insufficient
                && !policy_carrying
                && !node_failure
                && !dead_next
                && !expiry_too_far
            {
                return;
            }
            let Some(erring_idx) = erring_hop_index(part, data) else {
                return;
            };
            log::trace!(
                "part {} ({}) failed at hop {erring_idx} {}: \
                 {} ({failcode:#x})",
                part.part_index,
                part.payment_hash,
                part.hops[erring_idx].scidd,
                failcode_name(failcode),
            );
            let transit_end = if fee_insufficient {
                erring_idx.saturating_sub(1)
            } else {
                erring_idx
            };
            for hop in part.hops[..transit_end].iter().filter(|h| !h.ours) {
                inform(
                    state,
                    &mut rpc,
                    &hop.scidd,
                    hop.amount_msat,
                    Inform::Unconstrained,
                )
                .await;
            }
            if node_failure {
                let Some(node) = data["erring_node"].as_str() else {
                    return;
                };
                if state.self_id.get().map(String::as_str) == Some(node) {
                    return;
                }
                state
                    .overrides
                    .lock()
                    .expect("overrides lock")
                    .record_disabled_node(node, now_secs());
                note_feedback(state);
                log::trace!("node failure {failcode:#x}: disabling {node}");
                return;
            }
            if fee_insufficient {
                apply_fee_insufficient(state, part, erring_idx, data);
                return;
            }
            if policy_carrying {
                apply_policy_refresh(state, part, erring_idx, data);
                return;
            }
            let erring = &part.hops[erring_idx];
            if expiry_too_far {
                if !erring.ours {
                    record_exclusion(state, &erring.scidd);
                    log::debug!(
                        "expiry_too_far at {}: the forwarder's locktime limit; \
                         excluded",
                        erring.scidd,
                    );
                }
                return;
            }
            if !erring.ours {
                // A liquidity failure constrains at the amount that
                // could not pass; a dead next-channel is excluded
                // outright (1msat), aging out like any constraint.
                let msat = if dead_next { 1 } else { erring.amount_msat };
                inform(state, &mut rpc, &erring.scidd, msat, Inform::Constrained).await;
            }
        }
    }
}

/// Take a channel direction out of consideration for a while: an
/// exclusion in the in-memory override store, written into each
/// request's split layer as a 1msat constraint until it ages out
/// (overrides.rs).
fn record_exclusion(state: &State, scidd: &str) {
    state
        .overrides
        .lock()
        .expect("overrides lock")
        .record_exclusion(scidd, now_secs());
    note_feedback(state);
}

/// FEE_INSUFFICIENT (0x100c): the required fee at the erring node
/// is outbound_fee(erring/outgoing channel) + inbound_fee(incoming
/// channel), but the error names and carries the policy of the
/// OUTGOING channel only -- so decide which side is at fault by
/// comparing the fee the route allocated against the advertised
/// outbound policy (onion_error.rs).
///
/// InboundFee case: the incoming channel route[N-1] charges a bLIP-18
/// inbound fee, which CLN cannot pay and askrene cannot price --
/// exclude that channel for a while (the exclusion ages out, so
/// the channel recovers if the peer later drops the fee).  Never
/// our own channel: auto.localchans owns local truth.
///
/// Stale-outbound case: our gossip view of the outgoing channel is
/// stale.  Store the returned policy as an override; no exclusion
/// -- it would indict a channel whose only offense is a fee we
/// simply did not pay.
///
/// Unattributed case (blanked or absent update): a stale outbound
/// policy and an inbound fee are indistinguishable, so exclude
/// BOTH sides -- the outgoing channel, which gets no policy
/// refresh and would otherwise be re-proposed every request until
/// gossip catches up, and the incoming channel, whose inbound fee
/// may be the true cause.  A wrong exclusion costs one candidate
/// hop for one override-age and self-heals; not blocking the true
/// offender costs a failed part per request, indefinitely.
fn apply_fee_insufficient(state: &State, part: &Part, erring_idx: usize, data: &Value) {
    let erring = &part.hops[erring_idx];
    let incoming = erring_idx.checked_sub(1).map(|i| &part.hops[i]);
    let out_msat = erring.amount_msat;
    let alloc_msat = incoming
        .map(|h| h.amount_msat.saturating_sub(out_msat))
        .unwrap_or(0);
    let update = data["raw_message"].as_str().and_then(parse_chan_update);
    match classify_fee_insufficient(alloc_msat, out_msat, update.as_ref()) {
        FeeFault::InboundFee => {
            let Some(incoming) = incoming.filter(|h| !h.ours) else {
                return;
            };
            record_exclusion(state, &incoming.scidd);
            log::debug!(
                "fee_insufficient at {}: attributed to an inbound fee on \
                 the incoming channel {}; excluded",
                erring.scidd,
                incoming.scidd,
            );
        }
        FeeFault::StaleOutbound => {
            let cu = update.expect("StaleOutbound implies an update");
            log::debug!(
                "fee_insufficient at {}: stale outbound policy \
                 (allocated {}msat; advertised base={} prop={} \
                 min={} max={} cltv={} enabled={} inbound_fee={:?})",
                erring.scidd,
                eng(alloc_msat),
                cu.fee_base_msat,
                cu.fee_proportional_millionths,
                eng(cu.htlc_minimum_msat),
                eng(cu.htlc_maximum_msat),
                cu.cltv_expiry_delta,
                cu.enabled,
                cu.inbound_fee,
            );
            store_or_escalate(state, erring, cu);
        }
        FeeFault::Unattributed => {
            for hop in std::iter::once(erring).chain(incoming).filter(|h| !h.ours) {
                record_exclusion(state, &hop.scidd);
                log::debug!(
                    "fee_insufficient at {}: blanked or absent update; \
                     excluded {}",
                    erring.scidd,
                    hop.scidd,
                );
            }
        }
    }
}

/// Store a returned policy as an override for future request
/// layers, unless the forwarder returned the identical policy we
/// already applied -- then another refresh changes nothing (its
/// enforcement diverges from what it signs) and the channel is
/// excluded instead.  Our own channels are skipped:
/// auto.localchans owns local truth.
fn store_or_escalate(state: &State, hop: &PartHop, cu: ChanUpdate) {
    if hop.ours {
        return;
    }
    let now = now_secs();
    {
        let mut overrides = state.overrides.lock().expect("overrides lock");
        if overrides.is_repeat(&hop.scidd, &cu, now) {
            overrides.record_exclusion(&hop.scidd, now);
            log::debug!(
                "{}: enforcement diverges from its advertised policy; \
                 excluded",
                hop.scidd
            );
        } else {
            overrides.record_policy(&hop.scidd, cu, now);
            log::debug!("policy override stored for {}", hop.scidd);
        }
    }
    note_feedback(state);
}

/// A failure naming the outgoing channel's published policy: our
/// gossip view is behind what the forwarder enforces.  Store the
/// embedded update as an override for future request layers.
///
/// With no usable update (privacy-conscious forwarders blank it),
/// the policy cannot be refreshed; exclude the direction for a
/// while instead -- otherwise askrene keeps re-proposing a channel
/// the forwarder just refused.
fn apply_policy_refresh(state: &State, part: &Part, erring_idx: usize, data: &Value) {
    let erring = &part.hops[erring_idx];
    let Some(cu) = data["raw_message"].as_str().and_then(parse_chan_update) else {
        if !erring.ours {
            record_exclusion(state, &erring.scidd);
            log::debug!(
                "{}: policy failure with blanked update; excluded",
                erring.scidd
            );
        }
        return;
    };
    store_or_escalate(state, erring, cu);
}

/// Log a per-hop breakdown of a part's route: the amount entering
/// and leaving each hop (the difference is that hop's fee) and the
/// cltv stack.  One line per hop, greppable by payment_hash.
/// Trace level: the per-part summary in notify_part is the
/// day-to-day line.
fn log_route(part_index: u64, payment_hash: &str, path: &[Value]) {
    for (i, hop) in path.iter().enumerate() {
        log::trace!(
            "part {part_index} ({payment_hash}) hop {i} {} \
             amount {}->{} cltv {}->{}",
            hop["short_channel_id_dir"].as_str().unwrap_or("?"),
            eng(hop["amount_in_msat"].as_u64().unwrap_or(0)),
            eng(hop["amount_out_msat"].as_u64().unwrap_or(0)),
            hop["cltv_in"].as_u64().unwrap_or(0),
            hop["cltv_out"].as_u64().unwrap_or(0),
        );
    }
}

/// Broadcast one part's terminal state.  Best-effort: a failed
/// notification must not fail the part.  Every terminal part
/// passes through here, so this is also where each part gets its
/// one summary log line (debug; the per-hop detail is at trace).
/// In that line each label follows its value and unit, so the
/// padding of a right-aligned number falls between fields and not
/// between a label and its value.
async fn notify_part(plugin: &Plugin<State>, label: &Option<String>, part: &Part) {
    let req = label.as_deref().unwrap_or("?");
    let prob = match part.probability_ppm {
        Some(p) => format!(", {:>5}% probability", percent(p)),
        None => String::new(),
    };
    if part.status == "complete" {
        let fee = part.fee_msat();
        let ppm = if part.planned_msat > 0 {
            fee.saturating_mul(1_000_000) / part.planned_msat
        } else {
            0
        };
        log::debug!(
            "req {req}: part {:>2}/{:>2} complete: {:>13} msat delivered, \
             {:>9} msat fee ({:>6} ppm){prob}",
            part.part_index,
            part.parts_total,
            eng(part.delivered_msat()),
            eng(fee),
            eng(ppm),
        );
    } else {
        // Column widths: scidds run to 17 chars, the longest common
        // failcode name (TEMPORARY_CHANNEL_FAILURE) to 25, and part
        // amounts to 13 grouped digits (a 1.1 BTC part) -- padded so
        // a screen of part lines reads as a table.
        let geometry = match (part.hops_short, &part.erring_scidd) {
            (Some(n), Some(s)) => format!(" {n:>2} hops short at {s:<17}"),
            _ => String::new(),
        };
        let code = match part.failcode {
            Some(c) => format!(": {:<25} ({c:#x})", failcode_name(c)),
            None => String::new(),
        };
        let planned_fee = part.planned_sent_msat.saturating_sub(part.planned_msat);
        log::debug!(
            "req {req}: part {:>2}/{:>2} failed{geometry}{code}, \
             {:>13} msat planned ({:>6} ppm){prob}",
            part.part_index,
            part.parts_total,
            eng(part.planned_msat),
            eng(fee_ppm(planned_fee, part.planned_msat).unwrap_or(0)),
        );
    }
    let mut payload = part.json();
    payload["label"] = json!(label);
    if let Err(e) = plugin
        .send_custom_notification(TOPIC_PART.to_string(), payload)
        .await
    {
        log::warn!("could not send {TOPIC_PART} notification: {e}");
    }
}

/// Follow one still-pending part to its terminal state and emit its
/// notification.  Runs detached, past the RPC response.
async fn background_watch(
    plugin: Plugin<State>,
    rpc_path: PathBuf,
    label: Option<String>,
    mut part: Part,
) {
    let outcome = async {
        let mut rpc = ClnRpc::new(&rpc_path)
            .await
            .map_err(|e| anyhow!("rpc connect: {e}"))?;
        Ok::<_, Error>(
            rpc.call_raw::<Value, Value>(
                "waitsendpay",
                &json!({"payment_hash": part.payment_hash}),
            )
            .await,
        )
    }
    .await;
    let mut fail_data: Option<Value> = None;
    match outcome {
        Ok(Ok(_)) => {
            part.status = "complete";
            part.hops_short = Some(0);
        }
        Ok(Err(e)) => {
            part.status = "failed";
            part.detail = Some(match &e.data {
                Some(data) => format!("{} data={data}", e.message),
                None => e.message.clone(),
            });
            fail_data = e.data.clone();
            if let Some(data) = &fail_data {
                part.note_failure(data);
            }
            drop_claim(plugin.state(), &part.payment_hash);
        }
        Err(e) => {
            log::warn!(
                "xrebalance: lost watcher for part {} ({}): {e}",
                part.part_index,
                part.payment_hash
            );
            return;
        }
    }
    notify_part(&plugin, &label, &part).await;
    match (part.status, &fail_data) {
        ("complete", _) => apply_feedback(plugin.state(), &part, None).await,
        ("failed", Some(data)) => apply_feedback(plugin.state(), &part, Some(data)).await,
        _ => {}
    }
    // Tell the owning request loop this part's terminal state, so a
    // failure releases its pending reservation instead of sitting as
    // pending to the end of the request.  Written after the feedback:
    // a part that fails inside its round has its feedback written
    // before the next round plans, and the released amount must not
    // reach a new round without the constraint the failure produced.
    plugin
        .state()
        .detached_outcomes
        .lock()
        .expect("detached outcomes lock")
        .insert(
            part.payment_hash.clone(),
            DetachedOutcomeRecord {
                failed: part.status == "failed",
                planned_msat: part.planned_msat,
                planned_sent_msat: part.planned_sent_msat,
                source_scid: scid_of(&part.first_hop),
                dest_scid: scid_of(&part.return_hop),
                liquidity_failed_path: (part.status == "failed"
                    && part.failcode == Some(WIRE_TEMPORARY_CHANNEL_FAILURE))
                .then(|| part.hops.iter().map(|h| h.scidd.clone()).collect()),
                created: now_secs(),
            },
        );
}

/// The terminal outcome of a detached part, written by its
/// background watcher for the owning request.  The request folds it
/// into its totals: a failed part gives its reservation back, a
/// completed part is counted as delivered.
#[derive(Clone)]
pub struct DetachedOutcomeRecord {
    pub failed: bool,
    pub planned_msat: u64,
    pub planned_sent_msat: u64,
    pub source_scid: String,
    pub dest_scid: String,
    /// The scidd path, but only when the part failed for liquidity
    /// (temporary_channel_failure): the owning request merges it
    /// into its retry-stop ledger when the reservation is released,
    /// so a later round cannot re-plan the failed route one msat
    /// lower, round after round.
    pub liquidity_failed_path: Option<Vec<String>>,
    /// For pruning records whose request never collected them.
    pub created: u64,
}

/// One round's executed outcome: the rendered response plus the
/// totals the request loop (main.rs) accounts across rounds.
pub struct ExecOutcome {
    pub response: Value,
    pub delivered_msat: u64,
    pub fee_msat: u64,
    /// Planned delivery of parts still in flight at the snapshot
    /// close; the loop treats it as committed.
    pub pending_msat: u64,
    /// Payment hashes of those in-flight parts: their watchers write
    /// terminal outcomes to State.detached_outcomes, and the request
    /// loop reconciles them.
    pub detached: Vec<String>,
    /// Planned fees of those in-flight parts, reserved against an
    /// absolute (msat) budget.
    pub pending_fee_msat: u64,
    /// Committed flow by target channel: what crossed each source
    /// (sent, fees included) and landed in each destination
    /// (delivered).  The loop draws these down from the per-target
    /// limits, so a limit is one pot across the rounds, like an
    /// absolute fee budget.
    pub source_committed_msat: HashMap<String, u64>,
    pub dest_committed_msat: HashMap<String, u64>,
    /// The parts that failed for liquidity, by path, with the
    /// amount each was to deliver: what the request loop (main.rs)
    /// checks the next plan against before sending it.
    pub liquidity_failed: HashMap<Vec<String>, u64>,
}

/// The channel half of a "scid/dir" string.
pub(crate) fn scid_of(scidd: &str) -> String {
    scidd.split_once('/').map_or(scidd, |(s, _)| s).to_owned()
}

/// Sum committed flow by target channel over the complete and
/// pending parts.  A pending part may yet settle, so its planned
/// amounts are spoken for; if it later fails, the request
/// under-delivers through that target rather than overshooting its
/// limit.
fn committed_by_target(parts: &[Part]) -> (HashMap<String, u64>, HashMap<String, u64>) {
    let mut by_source: HashMap<String, u64> = HashMap::new();
    let mut by_dest: HashMap<String, u64> = HashMap::new();
    for p in parts.iter().filter(|p| p.status != "failed") {
        *by_source.entry(scid_of(&p.first_hop)).or_default() += p.planned_sent_msat;
        *by_dest.entry(scid_of(&p.return_hop)).or_default() += p.planned_msat;
    }
    (by_source, by_dest)
}

/// The parts that failed with temporary_channel_failure, by path,
/// each with the amount it was to deliver.
fn liquidity_failed_by_path(parts: &[Part]) -> HashMap<Vec<String>, u64> {
    parts
        .iter()
        .filter(|p| p.status == "failed" && p.failcode == Some(WIRE_TEMPORARY_CHANNEL_FAILURE))
        .map(|p| {
            (
                p.hops.iter().map(|h| h.scidd.clone()).collect(),
                p.planned_msat,
            )
        })
        .collect()
}

/// Bundle the terminal render with the cross-round totals.
fn outcome(params: &XRebalanceParams, plan: &PlanResult, parts: &[Part]) -> ExecOutcome {
    let pending: Vec<&Part> = parts.iter().filter(|p| p.status == "pending").collect();
    let (source_committed_msat, dest_committed_msat) = committed_by_target(parts);
    ExecOutcome {
        liquidity_failed: liquidity_failed_by_path(parts),
        delivered_msat: parts.iter().map(Part::delivered_msat).sum(),
        fee_msat: parts.iter().map(Part::fee_msat).sum(),
        pending_msat: pending.iter().map(|p| p.planned_msat).sum(),
        pending_fee_msat: pending
            .iter()
            .map(|p| p.planned_sent_msat.saturating_sub(p.planned_msat))
            .sum(),
        source_committed_msat,
        dest_committed_msat,
        detached: pending.iter().map(|p| p.payment_hash.clone()).collect(),
        response: render(params, plan, parts),
    }
}

pub async fn execute(
    plugin: &Plugin<State>,
    params: &XRebalanceParams,
    plan: &PlanResult,
    started: std::time::Instant,
) -> Result<ExecOutcome, Error> {
    let state = plugin.state();
    let mut parts: Vec<Part> = Vec::new();

    if plan.routes.is_empty() {
        return Ok(outcome(params, plan, &parts));
    }

    // Prune stale claims once per request, and with them any detached
    // outcome records a finished request never collected.
    {
        let cutoff = now_secs().saturating_sub(CLAIM_MAX_AGE_SECS);
        let mut claims = state.claims.lock().expect("claims lock");
        claims.retain(|_, c| c.created >= cutoff);
        state
            .detached_outcomes
            .lock()
            .expect("detached outcomes lock")
            .retain(|_, r| r.created >= cutoff);
    }

    let label = format!(
        "xrebalance/{}",
        params.label.as_deref().unwrap_or("unlabeled")
    );

    let mut rpc = ClnRpc::new(&state.rpc_path)
        .await
        .map_err(|e| anyhow!("connecting to lightningd rpc: {e}"))?;

    for (i, route) in plan.routes.iter().enumerate() {
        let path = route["path"]
            .as_array()
            .ok_or_else(|| anyhow!("route without path"))?;
        let sp_route = path
            .iter()
            .map(|h| hop_to_sendpay(h, &plan.onion_scids))
            .collect::<Result<Vec<_>, _>>()?;
        let first = &path[0];
        let last = &path[path.len() - 1];
        let planned_msat = last["amount_out_msat"].as_u64().unwrap_or(0);

        // This part's own claim: fresh preimage and secret, so no
        // other part's settlement can be replayed against it, and
        // the delivered amount an arriving HTLC must offer in full
        // to settle (try_claim).
        let preimage: [u8; 32] = rand::random();
        let payment_secret: [u8; 32] = rand::random();
        let payment_hash = hex::encode(Sha256::digest(preimage));
        state.claims.lock().expect("claims lock").insert(
            payment_hash.clone(),
            Claim {
                preimage: hex::encode(preimage),
                payment_secret: hex::encode(payment_secret),
                amount_msat: planned_msat,
                created: now_secs(),
            },
        );

        let hops = path
            .iter()
            .enumerate()
            .map(|(h, hop)| {
                let scidd = hop["short_channel_id_dir"].as_str().unwrap_or_default();
                let scid = scidd.split_once('/').map(|(s, _)| s).unwrap_or_default();
                PartHop {
                    scidd: scidd.to_owned(),
                    onion_scid: plan
                        .onion_scids
                        .get(scidd)
                        .cloned()
                        .unwrap_or_else(|| scid.to_owned()),
                    amount_msat: hop["amount_out_msat"].as_u64().unwrap_or(0),
                    ours: h == 0 || h == path.len() - 1,
                }
            })
            .collect();
        let mut part = Part {
            part_index: (i + 1) as u64,
            parts_total: plan.routes.len() as u64,
            payment_hash: payment_hash.clone(),
            first_hop: first["short_channel_id_dir"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            return_hop: last["short_channel_id_dir"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            planned_msat,
            planned_sent_msat: first["amount_in_msat"].as_u64().unwrap_or(0),
            hops,
            probability_ppm: route["probability_ppm"].as_u64(),
            status: "pending",
            detail: None,
            hops_short: None,
            failcode: None,
            erring_scidd: None,
        };
        log_route(part.part_index, &part.payment_hash, path);
        // A standalone payment per part: no partid/groupid, and
        // amount_msat is this part's own delivered amount (required
        // for to-self payments).
        let sent = rpc
            .call_raw::<Value, Value>(
                "sendpay",
                &json!({
                    "route": sp_route,
                    "payment_hash": payment_hash,
                    "label": label,
                    "payment_secret": hex::encode(payment_secret),
                    "amount_msat": part.planned_msat,
                }),
            )
            .await;
        if let Err(e) = sent {
            part.status = "failed";
            part.detail = Some(format!("sendpay: {e}"));
            drop_claim(state, &part.payment_hash);
            notify_part(plugin, &params.label, &part).await;
        }
        parts.push(part);
    }

    // Snapshot window: wait (per-request part_wait, defaulting to
    // the xrebalance-part-wait option; 0 skips the wait) so fast
    // outcomes appear in the response; everything is ALSO notified.
    let wait_secs = params
        .part_wait
        .unwrap_or_else(|| state.part_wait_secs.load(Ordering::Relaxed));
    let waits = parts
        .iter()
        .enumerate()
        .filter(|_| wait_secs > 0)
        .filter(|(_, p)| p.status == "pending")
        .map(|(idx, p)| {
            let rpc_path = state.rpc_path.clone();
            let payment_hash = p.payment_hash.clone();
            let timeout = wait_secs;
            async move {
                let outcome = async {
                    let mut rpc = ClnRpc::new(&rpc_path)
                        .await
                        .map_err(|e| anyhow!("rpc connect: {e}"))?;
                    Ok::<_, Error>(
                        rpc.call_raw::<Value, Value>(
                            "waitsendpay",
                            &json!({
                                "payment_hash": payment_hash,
                                "timeout": timeout,
                            }),
                        )
                        .await,
                    )
                }
                .await;
                (idx, outcome)
            }
        });
    for (idx, outcome) in futures::future::join_all(waits).await {
        let part = &mut parts[idx];
        let mut fail_data: Option<Value> = None;
        let terminal = match outcome {
            Ok(Ok(_)) => {
                part.status = "complete";
                part.hops_short = Some(0);
                true
            }
            Ok(Err(e)) if e.code == Some(WAITSENDPAY_TIMEOUT) => {
                part.status = "pending";
                false
            }
            Ok(Err(e)) => {
                part.status = "failed";
                part.detail = Some(match &e.data {
                    Some(data) => format!("{} data={data}", e.message),
                    None => e.message.clone(),
                });
                fail_data = e.data.clone();
                if let Some(data) = &fail_data {
                    part.note_failure(data);
                }
                true
            }
            Err(e) => {
                part.status = "pending";
                part.detail = Some(format!("wait failed: {e}"));
                false
            }
        };
        if terminal {
            if part.status == "failed" {
                drop_claim(state, &part.payment_hash);
            }
            notify_part(plugin, &params.label, part).await;
            match (part.status, &fail_data) {
                ("complete", _) => apply_feedback(state, part, None).await,
                ("failed", Some(data)) => apply_feedback(state, part, Some(data)).await,
                _ => {}
            }
        }
    }

    // One line marking the end of the snapshot window: how long the
    // request has run and whether anything is still in flight (a
    // part settling later only shows up minutes down the log).
    if !parts.is_empty() {
        let req = params.label.as_deref().unwrap_or("?");
        let outstanding = parts.iter().filter(|p| p.status == "pending").count();
        let elapsed = started.elapsed().as_secs_f64();
        if outstanding == 0 {
            log::debug!(
                "req {req}: all {} part(s) settled, {elapsed:.1}s into \
                 the request",
                parts.len(),
            );
        } else {
            log::debug!(
                "req {req}: stopped waiting {elapsed:.1}s into the \
                 request, {outstanding} of {} part(s) still in flight",
                parts.len(),
            );
        }
    }

    // Every part still pending detaches: a background watcher
    // follows it to its terminal state and emits its notification.
    for part in parts.iter_mut().filter(|p| p.status == "pending") {
        if part.detail.is_none() {
            part.detail = Some("in flight; result follows via notification".into());
        }
        tokio::spawn(background_watch(
            plugin.clone(),
            state.rpc_path.clone(),
            params.label.clone(),
            part.clone(),
        ));
    }

    Ok(outcome(params, plan, &parts))
}

fn render(params: &XRebalanceParams, plan: &PlanResult, parts: &[Part]) -> Value {
    let delivered: u64 = parts.iter().map(Part::delivered_msat).sum();
    let fee: u64 = parts.iter().map(Part::fee_msat).sum();
    let pending: u64 = parts
        .iter()
        .filter(|p| p.status == "pending")
        .map(|p| p.planned_msat)
        .sum();
    json!({
        "status": "executed",
        "label": params.label,
        "amount_msat": params.amount_msat,
        "effective_amount_msat": plan.effective_amount_msat,
        "maxfee_msat": plan.maxfee_msat,
        "planned_msat": plan.delivered_msat,
        "planned_fee_msat": plan.fee_msat,
        "delivered_msat": delivered,
        "fee_msat": fee,
        "fee_ppm": fee_ppm(fee, delivered),
        "pending_msat": pending,
        "detail": plan.detail,
        "parts": parts.iter().map(Part::json).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicU64;
    use std::sync::{Arc, Mutex, OnceLock};

    fn test_state() -> State {
        State {
            rpc_path: PathBuf::new(),
            constraint_age: Arc::new(AtomicU64::new(6 * 60 * 60)),
            part_wait_secs: Arc::new(AtomicU64::new(0)),
            min_part_msat: Arc::new(AtomicU64::new(0)),
            min_probability_percent: Arc::new(AtomicU64::new(0)),
            max_rounds: Arc::new(AtomicU64::new(1)),
            repeat_wait_secs: Arc::new(AtomicU64::new(0)),
            repeats: Arc::new(Mutex::new(crate::repeat::Repeats::default())),
            final_cltv: Arc::new(AtomicU64::new(40)),
            request_gate: Arc::new(tokio::sync::Mutex::new(())),
            feedback_writes: Arc::new(AtomicU64::new(0)),
            claims: Arc::new(Mutex::new(HashMap::new())),
            min_claim_blocks: Arc::new(OnceLock::new()),
            detached_outcomes: Arc::new(Mutex::new(HashMap::new())),
            coalescer: Arc::new(Mutex::new(crate::coalesce::Coalescer::new(6 * 60 * 60))),
            overrides: Arc::new(Mutex::new(crate::overrides::Overrides::new(3600))),
            self_id: Arc::new(OnceLock::new()),
            constrain_channel: Arc::new(OnceLock::new()),
        }
    }

    fn hop(scidd: &str, amount_msat: u64, ours: bool) -> PartHop {
        PartHop {
            scidd: scidd.to_owned(),
            onion_scid: scidd.split_once('/').expect("scidd").0.to_owned(),
            amount_msat,
            ours,
        }
    }

    fn part(hops: Vec<PartHop>) -> Part {
        Part {
            part_index: 1,
            parts_total: 1,
            payment_hash: "00".repeat(32),
            first_hop: hops[0].scidd.clone(),
            return_hop: hops[hops.len() - 1].scidd.clone(),
            planned_msat: 0,
            planned_sent_msat: 0,
            hops,
            probability_ppm: None,
            status: "failed",
            detail: None,
            hops_short: None,
            failcode: Some(WIRE_FEE_INSUFFICIENT),
            erring_scidd: None,
        }
    }

    #[test]
    fn committed_by_target_counts_complete_and_pending() {
        let mut settled = part(vec![
            hop("100x1x0/0", 1_010, true),
            hop("200x1x0/1", 1_005, false),
            hop("300x1x0/0", 1_000, true),
        ]);
        settled.status = "complete";
        settled.planned_msat = 1_000;
        settled.planned_sent_msat = 1_010;
        let mut in_flight = settled.clone();
        in_flight.status = "pending";
        let mut failed = settled.clone();
        failed.status = "failed";
        let (by_source, by_dest) = committed_by_target(&[settled, in_flight, failed]);
        // Keyed by scid (limits name channels, not directions);
        // sources count sent, destinations delivered; the failed
        // part contributes nothing.
        assert_eq!(by_source, HashMap::from([("100x1x0".into(), 2_020)]));
        assert_eq!(by_dest, HashMap::from([("300x1x0".into(), 2_000)]));
    }

    /// The override store's current exclusions, sorted.
    fn exclusions(state: &State) -> Vec<String> {
        let mut v = state
            .overrides
            .lock()
            .expect("overrides lock")
            .snapshot(now_secs())
            .exclusions;
        v.sort();
        v
    }

    fn cu(prop: u32) -> ChanUpdate {
        ChanUpdate {
            enabled: true,
            cltv_expiry_delta: 144,
            htlc_minimum_msat: 1000,
            fee_base_msat: 0,
            fee_proportional_millionths: prop,
            htlc_maximum_msat: 1_000_000,
            inbound_fee: None,
        }
    }

    // An unattributable FEE_INSUFFICIENT (no raw_message, hence no
    // update) blocks both sides of the erring node: the erring
    // direction and the incoming channel.
    #[test]
    fn unattributed_fee_excludes_both_sides() {
        let state = test_state();
        let p = part(vec![
            hop("100x1x0/0", 1_010, true),
            hop("200x1x0/1", 1_005, false),
            hop("300x1x0/0", 1_000, false),
            hop("400x1x0/1", 1_000, true),
        ]);
        apply_fee_insufficient(&state, &p, 2, &json!({}));
        assert_eq!(exclusions(&state), vec!["200x1x0/1", "300x1x0/0"]);
    }

    // Our own channels are never excluded, each side judged
    // independently: erring at our return hop still excludes the
    // network incoming channel ...
    #[test]
    fn unattributed_fee_skips_our_channels_independently() {
        let state = test_state();
        let p = part(vec![
            hop("100x1x0/0", 1_010, true),
            hop("300x1x0/0", 1_000, false),
            hop("400x1x0/1", 1_000, true),
        ]);
        apply_fee_insufficient(&state, &p, 2, &json!({}));
        assert_eq!(exclusions(&state), vec!["300x1x0/0"]);
    }

    // ... and a route of only our own hops excludes nothing.
    #[test]
    fn unattributed_fee_with_only_our_hops_excludes_nothing() {
        let state = test_state();
        let p = part(vec![
            hop("100x1x0/0", 1_000, true),
            hop("400x1x0/1", 1_000, true),
        ]);
        apply_fee_insufficient(&state, &p, 1, &json!({}));
        assert!(exclusions(&state).is_empty());
    }

    // A forwarder returning the identical policy we already applied
    // escalates to an exclusion instead of another no-op refresh.
    #[test]
    fn repeat_policy_escalates_to_exclusion() {
        let state = test_state();
        let h = hop("200x1x0/1", 1_000, false);
        store_or_escalate(&state, &h, cu(10));
        assert!(exclusions(&state).is_empty());
        store_or_escalate(&state, &h, cu(10));
        assert_eq!(exclusions(&state), vec!["200x1x0/1"]);
    }

    // A policy-carrying failure with a blanked update excludes the
    // outgoing channel.
    #[test]
    fn blanked_policy_refresh_excludes_erring() {
        let state = test_state();
        let p = part(vec![
            hop("100x1x0/0", 1_010, true),
            hop("300x1x0/0", 1_000, false),
            hop("400x1x0/1", 1_000, true),
        ]);
        apply_policy_refresh(&state, &p, 1, &json!({}));
        assert_eq!(exclusions(&state), vec!["300x1x0/0"]);
    }
}

# xrebalance — askrene adapted for circular routing

A Core Lightning plugin that rebalances a node's channels by
moving funds between them via independent circular self-payments,
using [askrene] for route computation.  askrene only solves
point-to-point, so xrebalance adapts it by *node splitting*: each
request builds a layer that splits the local node into its two
roles — the real node originates the route, and a stand-in for its
inbound side terminates it, reachable only through copies of the
chosen destination channels.  Any route from the one to the other
is, on the wire, a circle back to the local node.  The adaptation
is expressed entirely through the public askrene layer API — no
askrene changes.  Runs on stock `lightningd`, v26.04 or later: the
askrene calls it makes have existed since v24.11 (`maxparts` since
v25.09), but only v26.04 and later have been tested.

## Quick start

Fill a depleted channel from a few well-stocked ones, spending at
most 300 ppm in fees:

    lightning-cli -k xrebalance \
        sources='["803480x1657x1", "805961x1795x1", "806464x855x0"]' \
        destinations='["848864x3313x1"]' \
        amount_msat=1000000000 \
        maxfee_ppm=300

xrebalance decides how to split the amount across the sources and
replans after failures until the amount moves or no route remains.
The response reports what was delivered and what it cost — and,
when nothing moved, the failed part that came closest.  Add
`dryrun=true` to see the same plan without moving funds.

To build and load the plugin, see [Installation](#installation).

## Why xrebalance

xrebalance is a low-level rebalance executor, in the spirit of
xpay: a high-level rebalancer decides what to move — which channels
to drain, which to fill, how much, at what price, when — and
xrebalance carries it out: routing, splitting into parts, claiming,
retrying, and using what each attempt showed.

- **Strict fees.**  `maxfee_ppm` (or `maxfee_msat`) is enforced at
  the askrene quote and again post-route; no per-part slippage.
- **Batch rebalancing.**  A request considers all its sources and
  destinations together in one min-cost-flow solve, which may split
  the amount across any pairing; per-channel caps, drawn down across
  the request, bound how much any one channel gives or receives.
- **Learns from outcomes.**  Part outcomes feed a persistent askrene
  layer and a short-lived override store, so later plans — within a
  request and across requests — use what earlier attempts found.
- **Partial delivery is normal.**  `amount_msat` is a ceiling; every
  settled part is liquidity moved; zero delivered is a result, not
  an error.
- **Multiple rounds.**  Up to `maxrounds` plan-execute rounds replan
  whatever has not yet moved; non-dryrun requests run one at a time,
  and the RPC returns when the rounds end, which paces a driver.
- **Independent parts.**  Each part has its own preimage and
  payment_hash, not an MPP set.  This allows immediate independent
  settlement without waiting for all parts.
- **A fragment floor.**  No part delivers less than
  `xrebalance-min-part-msat`, so plans do not fragment into many
  tiny transfers.
- **A probability floor.**  Optionally, a part whose success
  estimate from askrene is below
  `xrebalance-min-probability-percent` is not sent.  Off by default.
- **An HTLC slot cap.**  A channel holds at most `max_accepted_htlcs`
  outgoing HTLCs at once (CLN's `max-concurrent-htlcs`, 30 by
  default); parts past the free slots of their first hop are not
  sent.
- **Dryrun.**  A dryrun runs the same planner as execution and
  returns the plan execution would have used.
- **Per-part notifications.**  Each part's resolution is broadcast
  as an `xrebalance_part` notification, so a high-level rebalancer
  can track per-channel results without polling.

### What xrebalance handles

| when a request sees …                                                                                                                                                     | xrebalance …                                                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| a part settle                                                                                                                                                             | records every hop's proven liquidity in the persistent layer — success history that later plans, and later requests, build on                                                    |
| a hop report insufficient liquidity                                                                                                                                       | records the bound at the blocking hop — and the proven liquidity of every hop the part cleared on the way there — then replans the remainder                                     |
| its next plan only retry routes that already failed for liquidity in this request, within a fragment of the failed amounts, or 0.2% of the planned amount if that is more | ends the request unsent — a liquidity failure rules out the amount tried, not the route, so the next plan can be the same route one msat lower, or 0.1% lower, round after round |
| a failure expose stale gossip — it carries the outgoing channel's current fees/CLTV                                                                                       | overrides the stale values so the next plan prices the hop correctly; if the "refreshed" values equal what gossip already said, the channel is excluded instead                  |
| a forwarder report the next channel gone (`unknown_next_peer`) while gossip still advertises it                                                                           | temporarily excludes the channel                                                                                                                                                 |
| a forwarder refuse the HTLC's expiry as beyond its locktime limit (`expiry_too_far`), a limit gossip does not carry                                                       | temporarily excludes the channel                                                                                                                                                 |
| a peer charge a positive inbound fee — a surcharge the sender cannot price, so the hop fails `fee_insufficient` every time                                                | temporarily excludes the surcharging incoming channel                                                                                                                            |
| a `fee_insufficient` with its channel_update blanked (some forwarders zero it for privacy)                                                                                | cannot tell stale gossip from an inbound fee, so temporarily excludes both candidate channels — otherwise the next plan would repeat the failure; the exclusions expire          |
| a hop return a node-level error (`temporary_node_failure`, …)                                                                                                             | temporarily disables the node — excluding one channel would just re-route through the same node's other channels                                                                 |
| the returning HTLC offer less than the part delivered                                                                                                                     | declines to settle it — releasing the preimage against a short HTLC would let the last-hop peer dishonestly claim the full amount upstream                                       |
| the returning HTLC expire before the block the part asked for, or within fewer blocks than lightningd accepts on a final hop (`cltv-final`)                               | declines to settle it — with the preimage for an HTLC at or near its expiry, the last-hop peer could claim upstream, keep the HTLC in the channel, and take it back on-chain     |
| a plan put more parts on one of our channels than it has free HTLC slots                                                                                                  | drops the parts past the free slots for the round — channeld would refuse them unsent (`temporary_channel_failure`, "Too many HTLCs"), and askrene has no slot model             |
| no usable route at the asked amount (getroutes 205)                                                                                                                       | descends a ladder — 3/4, 1/2, 1/4, 1/8 of the amount — and plans the first amount the network can carry; a ladder run dry ends the request                                       |
| routes only over the fee budget (getroutes 206)                                                                                                                           | stops rather than descending: base fees weigh more at smaller amounts, so cheaper routes do not appear further down                                                              |

All of this expires: exclusions and node disables after
`xrebalance-override-age`, learned liquidity after
`xrebalance-constraint-age`, so channels and nodes return to the
plans as conditions change.

## Interface

    xrebalance sources=[src,...] destinations=[dst,...]
               amount_msat=N (maxfee_ppm=N | maxfee_msat=N)
               [label=...] [dryrun=true] [maxparts=N] [part_wait=N]
               [maxrounds=N] [min_probability_percent=N] [verbose=true]
               [repeat_wait=N]

Each `src`/`dst` element names one of the local node's channels,
optionally with a cap on how much this request moves through it —
at most that much drawn from a source, at most that much delivered
into a destination.  A bare scid, or a cap in three equivalent
spellings:

    "845123x1x0"                                  no cap
    "845123x1x0:250000"                           cap in msat
    "845123x1x0:250sat"                           msat/sat suffixes
    {"scid": "845123x1x0", "max_msat": 250000}    object form

The effective per-channel bound is always the **smaller** of the cap
and the channel's live liquidity; a cap of 0 excludes the channel
from this request.  A source's cap bounds what crosses the channel —
delivered amount plus downstream fees.  The solver packs a source in
flow units of about a thousandth of the amount, so a cap is honored
to within one unit, not to the msat.  The planner writes each source
bound one msat short of a unit multiple: the packing stops a whole
unit under the bound, and that unit is left for the per-part fees
and the commitment-fee reserve askrene adds on channels this node
opened, which the solver's refine stage charges against the same
bound.  Programs composing JSON (CLBOSS) should prefer the object
form; the string forms are for humans at a CLI.

`amount_msat` remains the request-wide ceiling.  The planner clamps
it to what the channels can carry: the smaller of the summed source
bounds — less the fee budget, since fees ride the source channels on
top of the delivered amount, and less the flow units the solver's
packing can lose to rounding, two per source and one more — and the
summed destination bounds.  In particular, an `amount_msat` larger
than a source can carry drains the source rather than planning
nothing.

askrene plans for payments, where delivering less than the asked
amount is failure, so each solve is all-or-nothing.  A rebalance
has no such floor — whatever moves is kept — so when no route
exists at the clamped amount (one thin corridor is enough, since
a clamp at the destination bound requires saturating every
destination exactly), the planner **descends a ladder** — retrying
the solve at 3/4, 1/2, 1/4, then 1/8 of the amount — and plans
the first amount the network can carry.  The amount planning
settled on (clamp, then ladder) is reported as
`effective_amount_msat`; dryruns run the same planner, so a
dryrun's result is the plan execution would have used.

Fee budgets under the ladder: a `maxfee_ppm` budget re-derives at
each rung, so the *rate* you set holds at any size.  An absolute
`maxfee_msat` budget stands as given at every rung — at smaller
rungs it therefore permits a proportionally higher fee *rate*,
up to the full budget on an eighth of the amount.  Prefer
`maxfee_ppm` when the amount is a ceiling rather than a target;
it is the consistent form under both clamping and descent.  A
too-expensive result (getroutes 206) never descends: base fees
weigh proportionally more at smaller amounts, so cheaper routes
do not appear further down.

askrene reports a success estimate with every route
(`probability_ppm`): the product over the hops of a linear estimate
between each channel's known minimum and maximum liquidity.  With a
**probability floor** set — `min_probability_percent`, a whole
percentage defaulting to the `xrebalance-min-probability-percent`
option — a planned part whose estimate is below the floor is dropped
and not sent.  The unit is percent, not ppm, so the value does not
read as a fee rate.  Nothing is recorded for a dropped part, so the
check keeps no state; when every part of a plan is dropped the round
sends nothing and the request ends as when no route is found.  The
floor is off by default (0).  Each part's estimate appears in the
log and in its notification.  A channel with nothing recorded has
minimum 0 and maximum its capacity, so a part well below the
capacity rates near 100%; a low estimate comes from a hop whose
recorded maximum is near the part's amount, set by an earlier
liquidity failure.  Such parts sometimes succeed, and the
liquidity they prove serves the parts that follow.

Each of our channels holds at most `max_accepted_htlcs` outgoing
HTLCs at once — CLN's `max-concurrent-htlcs`, 30 by default — and
channeld refuses the add past that count with
`temporary_channel_failure` ("Too many HTLCs") before the part
leaves the node.  askrene has no slot model, so a solve that splits
the amount into many parts can put more of them on one first-hop
channel than it has slots.  The planner counts each channel's free
slots when it reads the channels — the limit less the HTLCs in
flight on it, forwards and earlier parts included — and drops the
parts past them, in plan order.  As with the floor, nothing is
recorded for a dropped part, and a plan left with no parts ends the
request as when no route is found; the next round counts again.

The parts of one request are **independent payments, not an MPP
set**: each carries its own preimage, payment_hash, and secret.
Besides letting each part settle on its own, this means a node
routing two parts cannot use the first part's preimage to claim
the second, and intermediates cannot correlate the parts.  (The
short-HTLC and expiry checks are in the table above.)  Returning
parts are claimed via the `htlc_accepted` hook — the plugin's only
hook.

One `xrebalance_part` notification is broadcast per part reaching a
terminal state, carrying the part's own payment_hash, its
part_index, first-hop scid, real return-hop scid, delivered and fee
amounts, success estimate (`probability_ppm`), status, and the
caller's `label` — the request-level correlator, and enough for
callers to keep accurate per-channel books without polling.

The response leads with the outcome: request totals plus a
`summary` block — round and part counts, delivered and fee totals,
and, when nothing moved, a `closest_miss` naming the failed part
that came closest to succeeding.  `verbose=true` adds the per-round
detail: each round's parts with their payment_hashes (the durable
identifiers) and failure details.  Either way the response is a
snapshot bounded by the window — `part_wait` seconds (0 = return
immediately), defaulting to the `xrebalance-part-wait` option —
and parts still pending continue on their own; their notifications
arrive when they resolve.

A part still pending when its round's window closes stays reserved
while it is in flight: its amount, its fee under a `maxfee_msat`
budget, and its share of the per-channel caps count as committed, so
a later round does not plan them again.  Each round, and the
response, first take in the parts that have resolved since.  A part
that failed gives its reservation back, and the next round can plan
that amount again.  A part that completed is added to the delivered
and fee totals and keeps its share of the caps.  The `summary` counts
such a part at its outcome, while its entry under `rounds` keeps the
pending status it had when its round ended; `pending_msat` and
`parts_pending` cover only the parts still in flight when the
response is built.

`more_to_explore_now` in the response says whether the same request,
sent again right away, could end differently.  It is `false` when the
request delivered nothing, left nothing pending, and nothing changed
after its last plan: nothing was recorded and no late part gave its
reservation back.  The next request would then start from the same
balances and plan the same routes, so a caller can wait before
repeating it.  The last plan decides, not the whole request: a
request that failed parts in round 1 and then found no route, or only
repeats of the routes it had failed, has already planned with what
round 1 recorded and reports `false`.  `false` holds only for now: a
channel balance that moves, or a recorded constraint that expires,
changes the next plan.  Every other outcome reports `true`, including
a request ended by an error in a later round.  A request with
`maxrounds=1` returns its single round without the field.

A request that reported `false` is remembered, and the same request
sent again within the repeat wait is not planned.  Its response comes
at once: `status` is `skipped`, `rounds_run` is 0,
`more_to_explore_now` is `false`, and `stop_reason` says how long ago
the remembered request ended.  The repeat wait is `repeat_wait`
seconds, defaulting to the `xrebalance-repeat-wait` option and never
longer than `xrebalance-constraint-age`; 0 plans the request now.
Two requests are the same when they name the same sources and
destinations with the same caps, the same amount, the same fee budget
in the same form, and the same `maxparts` and
`min_probability_percent`.  The label and the order of the channels
do not count.  Each remembered request has its own time, and other
requests in between do not end it.  It ends early when the spendable
amount of one of its sources, or the receivable amount of one of its
destinations, differs by 1% of the channel's capacity from what it
was when the request started.  Changing an option with
`setconfig` drops every remembered request, and so does a plugin
restart.  A dryrun and a request with `maxrounds=1` are always
planned.

## Checking on it

    lightning-cli xrebalance-stats

reports the plugin version, the effective option values, and what
the plugin has learned.  The `layer` block summarizes the persistent
askrene layer: how many constraints it holds, split into minimums
(liquidity a part proved) and maximums (bounds a failure found), how
many channel directions they cover, how deep they stack per
direction, and the timestamps of the oldest and newest.  The
`overrides` block counts the short-lived learned overrides — policy
refreshes, node disables, channel exclusions; `claims` counts parts
still in flight; `coalescer_entries` counts the cache that
suppresses redundant layer writes; `feedback_writes` counts the
writes of learned state since the plugin started.  The `repeats`
block counts the requests remembered as having nothing more to
explore, and the requests answered without a plan since the plugin
started.

The plugin creates the layer on the first request that has an amount
to move.  While the layer does not exist, the `layer` block is
`{"exists": false}`.

Run it after a request, or when a plan looks wrong, to see what the
layer has learned and how old that knowledge is.  `channel_updates`,
`disabled_nodes`, and `created_channels` in the layer block belong
to the per-request layers and should read zero in the persistent
one.  The full layer contents are available from `lightning-cli
askrene-listlayers layer=xrebalance`.

The command reports the counts for the moment it is called.  For a
history, the plugin writes one line to the log, at debug level, when
it starts and on every full hour:

    stats: layer constraints=5200 constraint_scidds=1800 dirs_with_max=1200 dirs_with_min=700 oldest_constraint_age=21540 newest_constraint_age=12 constraint_age=21600; overrides exclusions=30 channel_updates=2 disabled_nodes=0; feedback_writes=48000

The names are those of `xrebalance-stats`.  The two ages are in
seconds.  `constraint_age` is the option value in effect.  The
difference in `feedback_writes` between two lines is the number of
writes in that hour.  While the layer does not exist the line reads
`stats: layer absent; ...`.

## Configuration

All options are dynamic — adjustable at runtime via `lightning-cli
setconfig`, so tuning never requires a plugin restart.

| option                                         | default | meaning                                                                                                                      |
| ---------------------------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `xrebalance-constraint-age=<seconds>`          | 21600   | expiry of learned constraints                                                                                                |
| `xrebalance-override-age=<seconds>`            | 3600    | expiry of learned overrides: policy refreshes, node disables, channel exclusions                                             |
| `xrebalance-part-wait=<seconds>`               | 30      | default snapshot window                                                                                                      |
| `xrebalance-min-part-msat=<msat>`              | 1000000 | fragment floor: the least a part may deliver                                                                                 |
| `xrebalance-min-probability-percent=<percent>` | 0       | probability floor: the least success estimate, in percent, a part may have (`min_probability_percent` overrides; 0 disables) |
| `xrebalance-max-rounds=<n>`                    | 50      | plan-execute rounds per request (`maxrounds` overrides; ignored on dryrun)                                                   |
| `xrebalance-repeat-wait=<seconds>`             | 1800    | time a request that reported nothing more to explore is not planned again (`repeat_wait` overrides; 0 disables)              |
| `xrebalance-final-cltv=<blocks>`               | 40      | final-hop cltv delta for return legs: slack for the removal handshake before lightningd's fulfilled-HTLC close deadline      |

## Installation

For general plugin installation instructions see the
[plugins repo README][plugins-install].

### Building from source

With a [rustup]-installed Rust toolchain:

    git clone https://github.com/ksedgwic/xrebalance.git
    cd xrebalance
    cargo build --release

The binary is at `target/release/xrebalance`.
`./install-versioned.sh` builds and installs it under a
git-described versioned name with a stable `xrebalance` symlink:
reverting is re-pointing the symlink, and the running version is
visible in the filename and in the plugin's log prefix.

### Loading the plugin

Start it dynamically — the plugin can be started, stopped, and
restarted without restarting `lightningd`:

    lightning-cli plugin start /path/to/xrebalance

or load it at startup with a line in your CLN config file:

    plugin=/path/to/xrebalance

If you set `xrebalance-*` options in the config file, make sure
the plugin starts automatically with CLN (a `plugin=` line or a
symlink in your plugins folder): `lightningd` refuses to start
over options no plugin claims.

## Testing

Integration tests drive the real plugin binary against regtest
nodes via [pyln-testing]; nothing is mocked.  `lightningd`
(v26.04+) and `bitcoind` must be on PATH:

    cargo build
    cd tests
    LIGHTNINGD=/path/to/lightning/lightningd/lightningd uv run pytest

## Credits

Many thanks to [Lagrang3] and [daywalker90] for guidance and
inspiration.

## License

MIT

[askrene]: https://docs.corelightning.org/reference/getroutes
[plugins-install]: https://github.com/lightningd/plugins#installation
[rustup]: https://rustup.rs
[pyln-testing]: https://pypi.org/project/pyln-testing/
[Lagrang3]: https://github.com/Lagrang3
[daywalker90]: https://github.com/daywalker90

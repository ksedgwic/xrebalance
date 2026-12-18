"""End-to-end flow on a regtest triangle:

    l1 -> l2 -> l3 public; l3 -> l1 unannounced (the fill channel).

Covers: dryrun planning with translated final hops, the exact fee
(the network hops' charges, never our own first-hop policy), the
zero-budget zero-delivered result, real execution settled via the
claimer, the authoritative xrebalance_part notifications (in-window
and detached background watcher), and success feedback landing in
the persistent layer.
"""
import pytest
from pyln.client import RpcError
from pyln.testing.utils import only_one, sync_blockheight, wait_for


def hop_fee(base_msat, ppm, amount_msat):
    """What a policy charges to forward amount_msat (BOLT 7, floored
    as CLN computes it)."""
    return base_msat + amount_msat * ppm // 1_000_000


def test_xrebalance_flow(node_factory, bitcoind, plugin_opts):
    # l1's own fee policy is set apart from the defaults the other
    # nodes keep, so pricing it anywhere shows in the fee checks.
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[{**plugin_opts, 'fee-base': 2500, 'fee-per-satoshi': 500},
              {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']

    # The fill peer's channel_update must arrive before we can mirror
    # its policy.
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))
    fill_update = only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels'])['updates']['remote']
    chan23 = only_one([c for c in l1.rpc.listchannels(
        source=l2.info['id'])['channels']
        if c['destination'] == l3.info['id']])

    # The persistent layer is created by the first request; before
    # that the stats command reports it as absent.
    assert l1.rpc.call('xrebalance-stats')['layer'] == {'exists': False}
    # The plugin logged the same at its start.
    wait_for(lambda: l1.daemon.is_in_log(
        r'stats: layer absent; overrides exclusions=0 channel_updates=0 '
        r'disabled_nodes=0; feedback_writes=0'))

    # DRYRUN: plan only.
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            dryrun=True)
    assert res['status'] == 'planned', res
    assert res['delivered_msat'] == 100000, res
    # The plan wrote its bounds with askrene-constrain-channel where
    # the node has that command, with askrene-inform-channel
    # otherwise.
    try:
        l1.rpc.help('askrene-constrain-channel')
        write_command = 'askrene-constrain-channel'
    except RpcError:
        write_command = 'askrene-inform-channel'
    assert l1.daemon.is_in_log(
        f'liquidity facts are written with {write_command}')
    # The fee is what the two network hops charge: l3 on l3 -> l1 for
    # the delivered amount, l2 on l2 -> l3 for what it forwards
    # (delivered plus l3's fee).  Our own policy on the first hop is
    # paid to no one and must not appear (auto.sourcefree in the
    # getroutes layers).
    fee31 = hop_fee(fill_update['fee_base_msat'],
                    fill_update['fee_proportional_millionths'], 100000)
    fee23 = hop_fee(chan23['base_fee_millisatoshi'],
                    chan23['fee_per_millionth'], 100000 + fee31)
    expected_fee = fee23 + fee31
    assert res['fee_msat'] == expected_fee, res

    route = only_one(res['routes'])
    path = route['path']
    # Leaves via the named source channel, carrying no fee on it:
    # what we send is what l2 receives...
    assert path[0]['short_channel_id_dir'].startswith(src), res
    assert path[0]['amount_in_msat'] == path[0]['amount_out_msat'], res
    assert path[0]['amount_in_msat'] == 100000 + expected_fee, res
    # ...and comes home over the REAL fill channel, translated back
    # from the mirror by the plugin.
    fill_dir = 0 if l3.info['id'] < l1.info['id'] else 1
    assert path[-1]['short_channel_id_dir'] == f"{scid_fill}/{fill_dir}", res
    assert path[-1]['node_id_out'] == l1.info['id'], res
    # The return leg lands with the configured final-hop cltv slack
    # (xrebalance-final-cltv), giving the removal handshake room
    # before lightningd's fulfilled-HTLC close deadline.
    assert path[-1]['cltv_out'] == 40, res

    # Zero-delivered-is-a-result: an impossible budget plans nothing
    # but does not error.
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=0,
                            dryrun=True)
    assert res['status'] == 'planned', res
    assert res['delivered_msat'] == 0, res
    assert res['routes'] == [], res

    # Options are dynamic: setconfig adjusts them in place, without
    # a plugin restart (which would drop claims and learned state).
    l1.rpc.setconfig('xrebalance-part-wait', 60)
    assert l1.rpc.listconfigs('xrebalance-part-wait')[
        'configs']['xrebalance-part-wait']['value_int'] == 60
    l1.rpc.setconfig('xrebalance-final-cltv', 60)
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            dryrun=True)
    assert only_one(res['routes'])['path'][-1]['cltv_out'] == 60, res
    assert l1.rpc.call('xrebalance-stats')['options']['final_cltv'] == 60

    # EXECUTE: actually move the funds around the triangle.
    # maxrounds=1 pins the single-shot response shape (parts at top
    # level) that the assertions below read.
    before = only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels'])['to_us_msat']
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            maxrounds=1)
    assert res['status'] == 'executed', res
    part = only_one(res['parts'])
    assert part['status'] == 'complete', res
    assert res['delivered_msat'] == 100000, res
    assert part['first_hop'].startswith(src), res
    assert part['return_hop'] == f"{scid_fill}/{fill_dir}", res
    assert res['fee_msat'] == expected_fee, res
    assert part['fee_msat'] == expected_fee, res
    assert part['sent_msat'] == 100000 + expected_fee, res
    # askrene's success estimate for the route, carried from the plan
    # so the outcome can be joined to it.
    assert 0 <= part['probability_ppm'] <= 1_000_000, res

    # Our side of the fill channel grew by exactly the delivered
    # amount: the self-payment settled via the htlc_accepted claimer.
    wait_for(lambda: only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels'])['to_us_msat']
        == before + 100000)

    # The authoritative result channel: the subscriber plugin saw the
    # part's terminal notification.
    l1.daemon.wait_for_log(r"subscriber got xrebalance_part:.*'complete'")
    assert l1.daemon.is_in_log(
        r"subscriber got xrebalance_part:.*%s"
        % only_one(res['parts'])['payment_hash'])
    # The plan summary and the part's outcome line both carry the
    # estimate, so the two can be joined from the log alone.
    assert l1.daemon.is_in_log(
        r"planned 1 part\(s\), success probability "
        r"[0-9.]+/[0-9.]+/[0-9.]+% min/median/max per part, "
        r"expected delivery [0-9.]+% of the planned amount")
    assert l1.daemon.is_in_log(
        r"part +1/ +1 complete: .*, +[0-9.]+% probability")

    # Success feedback: the one NETWORK hop of the route (l2 -> l3;
    # first and return hops are ours and excluded) must now carry an
    # unconstrained record in the persistent xrebalance layer at (at
    # least) the amount that crossed it.
    scidd23 = f"{chan23['short_channel_id']}/{chan23['direction']}"
    xlayer = only_one(l1.rpc.askrene_listlayers('xrebalance')['layers'])
    cons = [c for c in xlayer['constraints']
            if c['short_channel_id_dir'] == scidd23]
    assert cons, xlayer
    assert max(c.get('minimum_msat', 0) for c in cons) >= 100000, cons

    # part_wait=0: the snapshot returns immediately with the part
    # pending; the detached background watcher follows it and emits
    # the terminal notification when it lands.
    before2 = only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels'])['to_us_msat']
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=50000, maxfee_msat=5000,
                            part_wait=0, maxrounds=1, label='zero-wait')
    assert res['status'] == 'executed', res
    assert only_one(res['parts'])['status'] == 'pending', res
    assert res['delivered_msat'] == 0, res
    wait_for(lambda: only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels'])['to_us_msat']
        == before2 + 50000)
    l1.daemon.wait_for_log(r"subscriber got xrebalance_part:.*'zero-wait'")

    # The stats command summarizes the persistent layer and the
    # in-memory stores.  After the transfers above: constraints
    # recorded, nothing but constraints in the layer, no lingering
    # claims (consumed on settle).
    stats = l1.rpc.call('xrebalance-stats')
    assert stats['layer']['exists'], stats
    assert stats['layer']['constraints'] >= 1, stats
    assert stats['layer']['channel_updates'] == 0, stats
    assert stats['layer']['disabled_nodes'] == 0, stats
    assert stats['layer']['created_channels'] == 0, stats
    assert stats['claims'] == 0, stats
    assert stats['layer']['dirs_with_min'] >= 1, stats
    assert stats['layer']['depth_max'] >= 1, stats
    assert stats['feedback_writes'] >= 1, stats


def test_remove_layer_relearns(node_factory, bitcoind, plugin_opts):
    """An external askrene-remove-layer between two equal successes.

    The coalescer must not remember the first success once the layer
    it mirrors is gone: the second, equal success would be suppressed
    as "already informed" (same bucket, no tightening), leaving the
    recreated layer without the constraint.  The second amount is
    equal, not larger -- a larger success tightens the bound and
    re-informs even without the cache clear.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))
    chan23 = only_one([c for c in l1.rpc.listchannels(
        source=l2.info['id'])['channels']
        if c['destination'] == l3.info['id']])
    scidd23 = f"{chan23['short_channel_id']}/{chan23['direction']}"

    def network_min():
        xlayer = only_one(l1.rpc.askrene_listlayers('xrebalance')['layers'])
        return max((c.get('minimum_msat', 0) for c in xlayer['constraints']
                    if c['short_channel_id_dir'] == scidd23), default=0)

    # First request completes, so the network hop's success reaches
    # the persistent layer (and the coalescer remembers informing it).
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            maxrounds=1, label='before-remove')
    assert res['status'] == 'executed', res
    assert only_one(res['parts'])['status'] == 'complete', res
    assert network_min() >= 100000

    # The layer is removed out from under the plugin.
    l1.rpc.askrene_remove_layer('xrebalance')
    stats = l1.rpc.call('xrebalance-stats')
    assert stats['layer']['exists'] is False, stats

    # Second request: the SAME amount over the same route.
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            maxrounds=1, label='after-remove')
    assert res['status'] == 'executed', res
    assert only_one(res['parts'])['status'] == 'complete', res

    # The recreated layer re-learned the network hop.
    assert network_min() >= 100000


def test_failure_feedback(node_factory, bitcoind, plugin_opts):
    """A network hop without the liquidity the plan assumes.

    askrene knows a network channel's capacity but not its balance
    split, so after l2 pays away most of its l2 -> l3 balance the
    plan still routes through it; the part then fails there with
    temporary_channel_failure.  The failure must surface as a failed
    part, a terminal notification, and a constrained record on the
    erring direction in the persistent layer -- and the next solve
    must refuse the now-known-infeasible route.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    # Drain l2 -> l3: after this l2 can forward well under the
    # 200_000_000 msat the rebalance will ask of it.
    l2.pay(l3, 900_000_000)
    wait_for(lambda: only_one(
        l2.rpc.listpeerchannels(l3.info['id'])['channels'])['spendable_msat']
        < 150_000_000)

    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=200_000_000, maxfee_msat=1_000_000,
                            maxrounds=1, label='starved')
    assert res['status'] == 'executed', res
    part = only_one(res['parts'])
    assert part['status'] == 'failed', res
    assert 'WIRE_TEMPORARY_CHANNEL_FAILURE' in part['detail'], res
    assert res['delivered_msat'] == 0, res
    assert res['pending_msat'] == 0, res

    l1.daemon.wait_for_log(r"subscriber got xrebalance_part:.*'failed'")
    # A failed part's line carries the estimate too.
    assert l1.daemon.is_in_log(
        r"part +1/ +1 failed.*, +[0-9.]+% probability")

    # Failure feedback: the erring direction (l2 -> l3) now carries a
    # constrained record in the persistent layer.
    chan23 = only_one([c for c in l1.rpc.listchannels(
        source=l2.info['id'])['channels']
        if c['destination'] == l3.info['id']])
    scidd23 = f"{chan23['short_channel_id']}/{chan23['direction']}"
    xlayer = only_one(l1.rpc.askrene_listlayers('xrebalance')['layers'])
    cons = [c for c in xlayer['constraints']
            if c['short_channel_id_dir'] == scidd23
            and 'maximum_msat' in c]
    assert cons, xlayer
    assert min(c['maximum_msat'] for c in cons) < 210_000_000, cons

    # The learned constraint reaches the next solve: the only route
    # is now known infeasible at the full amount, so the planner
    # descends the ladder and plans the first rung the constraint
    # admits (3/4 of the ask) instead of returning nothing.
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=200_000_000, maxfee_msat=1_000_000,
                            dryrun=True)
    assert res['status'] == 'planned', res
    assert res['effective_amount_msat'] == 150_000_000, res
    assert res['delivered_msat'] == 150_000_000, res
    assert res['routes'] != [], res


def test_scid_limits(node_factory, bitcoind, plugin_opts):
    """Per-scid caps: both syntax forms, the fee-aware amount clamp,
    caps binding inside one multi-source solve, and the zero-cap
    result.  Fee budget below: maxfee_msat=5000, so a binding source
    bound loses exactly 5000 msat of headroom to fees.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    # String form on the source: the cap clamps the whole request,
    # less the fee budget (the cap bounds what CROSSES the channel,
    # fees included), and the response reports the clamp.
    res = l1.rpc.xrebalance(sources=[f'{src}:60000'],
                            destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            dryrun=True)
    assert res['status'] == 'planned', res
    assert res['effective_amount_msat'] == 55000, res
    assert res['delivered_msat'] == 55000, res
    # The plan honors the cap on the wire: delivered plus fees stays
    # within what the source channel was allowed to carry.
    assert res['delivered_msat'] + res['fee_msat'] <= 60000, res

    # Object form on the destination: no fee headroom on that side
    # (the last hop delivers net of fees).
    res = l1.rpc.xrebalance(sources=[src],
                            destinations=[{'scid': scid_fill,
                                           'max_msat': 70000}],
                            amount_msat=100000, maxfee_msat=5000,
                            dryrun=True)
    assert res['effective_amount_msat'] == 70000, res
    assert res['delivered_msat'] == 70000, res

    # No caps and ample liquidity: nothing is clamped.
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            dryrun=True)
    assert res['effective_amount_msat'] == 100000, res

    # A cap of 0 on the only source: zero moved is a result, not an
    # error, and the detail names the binding side.
    res = l1.rpc.xrebalance(sources=[{'scid': src, 'max_msat': 0}],
                            destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            dryrun=True)
    assert res['status'] == 'planned', res
    assert res['delivered_msat'] == 0, res
    assert res['routes'] == [], res
    assert 'sources' in res['detail'], res

    # A malformed limit is a parameter error.
    with pytest.raises(RpcError, match='invalid limit'):
        l1.rpc.xrebalance(sources=[f'{src}:12.5sat'],
                          destinations=[scid_fill],
                          amount_msat=100000, maxfee_msat=5000)

    # Duplicate scids would make the caps ambiguous.
    with pytest.raises(RpcError, match='duplicate source'):
        l1.rpc.xrebalance(sources=[src, f'{src}:1000'],
                          destinations=[scid_fill],
                          amount_msat=100000, maxfee_msat=5000)

    # Two sources with individual caps, one solve: the full amount is
    # delivered while each source's first-hop flow (delivered plus
    # downstream fees) stays under its own cap -- the property the
    # caps exist for, enforced by the solver rather than post-hoc.
    # The amount sits above askrene's ~1000-sat single-path
    # threshold: below it the small-amount solver requires ONE path
    # carrying everything, and no capped-below-the-amount source can
    # provide that (nor could any split honor caps < amount).
    scid_src2, _ = l1.fundchannel(l2)
    caps = {src: 1_500_000, scid_src2: 3_000_000}
    res = l1.rpc.xrebalance(
        sources=[{'scid': s, 'max_msat': c} for s, c in caps.items()],
        destinations=[scid_fill],
        amount_msat=4_000_000, maxfee_msat=50_000, dryrun=True)
    assert res['effective_amount_msat'] == 4_000_000, res
    assert res['delivered_msat'] == 4_000_000, res
    per_src = {s: 0 for s in caps}
    for route in res['routes']:
        first = route['path'][0]
        scid0 = first['short_channel_id_dir'].split('/')[0]
        assert scid0 in per_src, res
        per_src[scid0] += first['amount_in_msat']
    # askrene's MCF solves in ~amount/1000 quantization units and may
    # sit one unit past a knowledge bound, so caps are honored to
    # routing granularity rather than to the msat.
    slop = 4_000_000 // 1000
    for s, cap in caps.items():
        assert per_src[s] <= cap + slop, (per_src, caps)
    # The capped-tighter source cannot cover the amount alone, so the
    # solve genuinely split.
    assert sum(1 for v in per_src.values() if v > 0) == 2, per_src

    # EXECUTE with a source cap: the settled outcome honors it too.
    before = only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels'])['to_us_msat']
    res = l1.rpc.xrebalance(sources=[f'{src}:60000'],
                            destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            maxrounds=1)
    assert res['status'] == 'executed', res
    assert res['effective_amount_msat'] == 55000, res
    assert res['delivered_msat'] == 55000, res
    wait_for(lambda: only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels'])['to_us_msat']
        == before + 55000)


def test_min_part_floor(node_factory, bitcoind, plugin_opts):
    """The fragment floor rides each destination mirror's
    htlc_minimum_msat, so askrene itself never plans a part
    delivering less: sub-floor flows are dropped in its refine
    stage and the remainder re-solved.  A floor above every ladder
    rung therefore yields no routes at all (the mirror is
    unusable), and a floor below the ask leaves planning intact.
    Dynamic: tuned via setconfig between requests.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    # Floor above the ask: every descent-ladder rung sits below the
    # floor, so no part can be planned at any rung.
    l1.rpc.setconfig('xrebalance-min-part-msat', 200_000)
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100_000, maxfee_msat=5_000,
                            dryrun=True)
    assert res['routes'] == [], res
    assert res['delivered_msat'] == 0, res

    # Sent for real, the request plans no part in round 1.  Nothing
    # moved and nothing was recorded, so the same request again
    # would end the same.
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100_000, maxfee_msat=5_000,
                            label='floored')
    assert res['stop_reason'].startswith('no further routes'), res
    assert res['rounds_run'] == 1, res
    assert res['more_to_explore_now'] is False, res

    # Floor below the ask: plans normally, and every planned part
    # delivers at least the floor.
    l1.rpc.setconfig('xrebalance-min-part-msat', 60_000)
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100_000, maxfee_msat=5_000,
                            dryrun=True)
    assert res['routes'], res
    for route in res['routes']:
        assert route['path'][-1]['amount_out_msat'] >= 60_000, res

    # The dynamic value is visible in the stats.
    stats = l1.rpc.call('xrebalance-stats')
    assert stats['options']['min_part_msat'] == 60_000, stats


def test_min_probability_floor(node_factory, bitcoind, plugin_opts):
    """The probability floor drops planned parts whose success
    estimate from askrene is below it; a plan left with no parts
    reports why and moves nothing.  Off by default (0), dynamic via
    setconfig, and overridable per request.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    ask = dict(sources=[src], destinations=[scid_fill],
               amount_msat=100_000, maxfee_msat=5_000, dryrun=True)

    # Off by default: the part is planned, and its estimate is high
    # but short of certain (one network hop with unknown liquidity).
    res = l1.rpc.xrebalance(**ask)
    estimate = only_one(res['routes'])['probability_ppm']
    assert 990_000 <= estimate < 1_000_000, res
    stats = l1.rpc.call('xrebalance-stats')
    assert stats['options']['min_probability_percent'] == 0, stats

    # A floor above the estimate drops the part: nothing is planned,
    # and the detail says why.
    l1.rpc.setconfig('xrebalance-min-probability-percent', 100)
    res = l1.rpc.xrebalance(**ask)
    assert res['routes'] == [], res
    assert res['delivered_msat'] == 0, res
    assert 'under the probability floor' in res['detail'], res
    assert l1.daemon.is_in_log(
        r"pruned 1 part\(s\) under the probability floor")

    # The per-request value overrides the option, in both directions.
    res = l1.rpc.xrebalance(**ask, min_probability_percent=0)
    assert only_one(res['routes'])['probability_ppm'] == estimate, res
    l1.rpc.setconfig('xrebalance-min-probability-percent', 0)
    res = l1.rpc.xrebalance(**ask, min_probability_percent=100)
    assert res['routes'] == [], res

    # A floor just under the estimate keeps the part.
    res = l1.rpc.xrebalance(**ask, min_probability_percent=99)
    assert only_one(res['routes'])['probability_ppm'] == estimate, res

    # Out-of-range values are refused, option and parameter alike.
    with pytest.raises(RpcError, match='at most 100'):
        l1.rpc.setconfig('xrebalance-min-probability-percent', 101)
    with pytest.raises(RpcError, match='at most 100'):
        l1.rpc.xrebalance(**ask, min_probability_percent=101)


def test_first_hop_slot_cap(node_factory, bitcoind, plugin_opts, hold_htlcs):
    """A channel holds at most max_accepted_htlcs outgoing HTLCs at
    once; channeld refuses the next add with "Too many HTLCs" before
    the part leaves.  The planner counts the free slots per first hop
    and drops the parts past them: a part on a channel whose slots
    are all in flight is not planned, and is again once one frees.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[{**plugin_opts, 'max-concurrent-htlcs': 1},
              {'plugin': hold_htlcs}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    chan12 = only_one(l1.rpc.listpeerchannels(l2.info['id'])['channels'])
    assert chan12['max_accepted_htlcs'] == 1, chan12
    src = chan12['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))
    ask = dict(sources=[src], destinations=[scid_fill],
               amount_msat=100_000, maxfee_msat=5_000, dryrun=True)

    def htlcs_out():
        return [h['direction'] for h in only_one(
            l1.rpc.listpeerchannels(l2.info['id'])['channels'])['htlcs']]

    # The one slot is free: the part is planned.
    res = l1.rpc.xrebalance(**ask)
    assert len(res['routes']) == 1, res

    # A payment l2 holds takes the slot ...
    inv = l2.rpc.invoice(1_000, 'hold', 'hold')
    hop = {'id': l2.info['id'], 'channel': src,
           'direction': int(l1.info['id'] > l2.info['id']),
           'amount_msat': 1_000,
           'delay': l2.rpc.listconfigs('cltv-final')['configs']
           ['cltv-final']['value_int']}
    l1.rpc.sendpay([hop], inv['payment_hash'],
                   payment_secret=inv['payment_secret'])
    wait_for(lambda: htlcs_out() == ['out'])

    # ... and the plan drops the part rather than send it to be
    # refused.
    res = l1.rpc.xrebalance(**ask)
    assert res['routes'] == [], res
    assert res['delivered_msat'] == 0, res
    assert res['detail'] == (
        'all 1 planned parts had no free HTLC slot on their first hop'), res
    assert l1.daemon.is_in_log(
        r"pruned 1 part\(s\) without a free HTLC slot on their first hop "
        r"\(100_000 msat foregone\): 1 on " + src + r" \(0 free\)")

    # Released, the slot frees and the part is planned again.  (l2
    # takes hold only once the HTLC is committed on its side, after
    # l1 already lists it.)
    l2.daemon.wait_for_log('holding htlc')
    assert l2.rpc.call('release-htlcs') == {'released': 1}
    l1.rpc.waitsendpay(inv['payment_hash'], timeout=60)
    wait_for(lambda: htlcs_out() == [])
    res = l1.rpc.xrebalance(**ask)
    assert len(res['routes']) == 1, res


def test_low_expiry_not_claimed(node_factory, bitcoind, plugin_opts,
                                lower_expiry):
    """The last-hop peer delivers the returning part with an expiry
    one block below the one the part's onion names.  Hash, secret
    and amount all match, since the onion is relayed intact.  The
    plugin must leave the HTLC to lightningd, which fails it: the
    peer gets no preimage and nothing moves.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {'plugin': lower_expiry}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    def fill_msat():
        return only_one(
            l1.rpc.listpeerchannels(l3.info['id'])['channels'])['to_us_msat']

    before = fill_msat()
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100_000, maxfee_msat=5_000,
                            maxrounds=1, label='low-expiry')
    assert res['status'] == 'executed', res
    part = only_one(res['parts'])
    assert part['status'] == 'failed', res
    assert res['delivered_msat'] == 0, res
    assert res['pending_msat'] == 0, res

    assert l3.daemon.is_in_log(r'forwarding [0-9a-f]{64} with expiry')
    assert l1.daemon.is_in_log(
        r"not resolving [0-9a-f]{64}: htlc expires at block \d+, "
        r"\d+ blocks away; the part's onion names block \d+")
    # lightningd's own final-hop check fails the HTLC.
    assert 'WIRE_FINAL_INCORRECT_CLTV_EXPIRY' in part['detail'], res
    assert fill_msat() == before
    assert l1.rpc.call('xrebalance-stats')['claims'] == 0


def test_late_part_not_claimed(node_factory, bitcoind, plugin_opts,
                               hold_htlcs):
    """The last-hop peer holds the returning part and delivers it,
    with the expiry its onion names, when fewer blocks remain than
    lightningd accepts on a final hop (cltv-final).  The plugin must
    leave the HTLC to lightningd, which fails it.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {'plugin': hold_htlcs}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    def fill_msat():
        return only_one(
            l1.rpc.listpeerchannels(l3.info['id'])['channels'])['to_us_msat']

    before = fill_msat()
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100_000, maxfee_msat=5_000,
                            part_wait=0, maxrounds=1, label='late')
    assert only_one(res['parts'])['status'] == 'pending', res
    l3.daemon.wait_for_log('holding htlc')

    # The part left with final_cltv + 1 blocks to its expiry.  Mine
    # until two fewer than cltv-final remain: too few for l1 to
    # claim, still enough for l3 to forward (its cltv-delta is 6).
    final_cltv = l1.rpc.call('xrebalance-stats')['options']['final_cltv']
    cltv_final = l1.rpc.listconfigs('cltv-final')[
        'configs']['cltv-final']['value_int']
    bitcoind.generate_block(final_cltv + 1 - (cltv_final - 2))
    sync_blockheight(bitcoind, [l1, l2, l3])
    assert l3.rpc.call('release-htlcs') == {'released': 1}

    l1.daemon.wait_for_log(
        r"not resolving [0-9a-f]{64}: htlc expires at block \d+, "
        r"%d blocks away; the part's onion names block \d+ and a claim "
        r"needs %d blocks" % (cltv_final - 2, cltv_final))
    l1.daemon.wait_for_log(r"subscriber got xrebalance_part:.*'failed'")
    assert fill_msat() == before
    wait_for(lambda: l1.rpc.call('xrebalance-stats')['claims'] == 0)


def test_retry_stop(node_factory, bitcoind, plugin_opts):
    """A liquidity failure teaches askrene that the erring channel
    carries less than the failed amount, stored as an upper bound one
    msat under it.  When an earlier crossing recorded a lower bound at
    or above that, askrene takes the lower bound as wrong and the
    channel as exactly known: the next solve fills it to the bound at
    no probability cost, so the same route is planned a little lower
    (one msat or one flow unit, depending on the askrene version)
    with the same high estimate; sent, it fails the same way, and the
    request would run to maxrounds a step at a time.  The loop must
    instead end, unsent, when a plan only retries routes this request
    already failed for liquidity within the retry tolerance of the
    amount.
    """
    # l1 -> l2 -> l3 is the corridor.  l1 -> l4 -> l3 charges
    # 3000 ppm and is wide: the solve at the full amount succeeds
    # with the excess on it, but every part over it is pruned
    # against the fee rate cap and never sent.
    l1, l2, l3, l4 = node_factory.get_nodes(
        4, opts=[plugin_opts, {}, {}, {'fee-per-satoshi': 3000}])
    node_factory.join_nodes([l1, l2, l3], wait_for_announce=True)
    node_factory.join_nodes([l1, l4], wait_for_announce=True)
    l4.fundwallet(11_000_000)
    scid43, _ = l4.fundchannel(l3, 10_000_000, wait_for_active=True)
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)
    bitcoind.generate_block(6)
    wait_for(lambda: len(l1.rpc.listchannels(scid43)['channels']) == 2)
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))
    src12 = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    src14 = only_one(
        l1.rpc.listpeerchannels(l4.info['id'])['channels'])['short_channel_id']

    # A delivered part records l2 -> l3 as good for 140M.
    res = l1.rpc.xrebalance(sources=[src12], destinations=[scid_fill],
                            amount_msat=140_000_000, maxfee_msat=100_000,
                            maxrounds=1, label='prime')
    assert res['delivered_msat'] == 140_000_000, res

    # Then l2 pays most of that side away, so the next 140M part
    # fails at l2 -> l3 and records an upper bound under the lower.
    l2.pay(l3, 800_000_000)
    wait_for(lambda: only_one(
        l2.rpc.listpeerchannels(l3.info['id'])['channels'])['spendable_msat']
        < 100_000_000)

    # 1000 ppm: the l4 corridor's parts are pruned; the corridor
    # takes the 60M above what l2 -> l3 is known good for.
    res = l1.rpc.xrebalance(sources=[src12, src14], destinations=[scid_fill],
                            amount_msat=200_000_000, maxfee_msat=200_000,
                            maxrounds=8, label='shave')
    assert res['status'] == 'executed', res
    assert res['stop_reason'].startswith(
        'stalled: every planned part retries a route'), res
    assert res['rounds_run'] == 1, res
    assert res['delivered_msat'] == 0, res
    # Round 1's failure was recorded before the last plan, and that
    # plan held only the retry: the same request again would plan
    # nothing new.
    assert res['more_to_explore_now'] is False, res
    # The estimate never saw the shave: the known channel scores 1.
    assert l1.daemon.is_in_log(
        r"req shave: part +1/ +1 failed.*, 100.0% probability")
    l1.daemon.wait_for_log(
        r"req shave: finished after 1 round\(s\): stalled: every planned "
        r"part retries a route")


def test_maxrounds(node_factory, bitcoind, plugin_opts):
    """The tenacious loop: an ask beyond what the channels can carry
    runs multiple rounds -- round 1 moves what fits, a later round
    replans the remainder, finds the sources and destination
    exhausted, and stops with a reason instead of an error.  The
    multi-round response carries request totals plus a summary;
    verbose=true adds the per-round snapshots; maxrounds=1 keeps
    the old shape.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    # Ask for roughly twice what the ~1M-sat corridor can carry.
    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=2_000_000_000,
                            maxfee_msat=100_000,
                            maxrounds=5, verbose=True, label='tenacious')
    assert res['status'] == 'executed', res
    assert res['rounds_run'] == len(res['rounds']), res
    assert 2 <= res['rounds_run'] <= 4, res
    assert res['delivered_msat'] >= 500_000_000, res
    assert res['stop_reason'], res
    # Liquidity moved, so the same request again starts elsewhere.
    assert res['more_to_explore_now'] is True, res
    assert res['summary']['rounds'] == res['rounds_run'], res
    assert res['summary']['delivered_msat'] == res['delivered_msat'], res
    assert res['summary']['parts_complete'] >= 1, res
    l1.daemon.wait_for_log(r"req tenacious: round 1/5: delivered")
    l1.daemon.wait_for_log(r"req tenacious: finished after \d+ round")


def test_repeat_skip(node_factory, bitcoind, plugin_opts):
    """A request that ended with nothing more to explore is
    remembered, and the same request sent again within the repeat
    wait is answered without a plan.  Each request has its own entry.
    The entry ends when a balance on one of the request's channels
    moves by 1% of the channel's capacity.  repeat_wait=0 on a
    request, or the option at 0, plans regardless.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    def source():
        return only_one(l1.rpc.listpeerchannels(l2.info['id'])['channels'])

    src = source()['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    # A floor above the ask: no part can be planned, and nothing is
    # recorded.
    l1.rpc.setconfig('xrebalance-min-part-msat', 200_000)
    ask = dict(sources=[src], destinations=[scid_fill],
               amount_msat=100_000, maxfee_msat=5_000)
    res = l1.rpc.xrebalance(**ask, label='first')
    assert res['status'] == 'executed', res
    assert res['rounds_run'] == 1, res
    assert res['more_to_explore_now'] is False, res

    # The same request again is answered from the table.
    res = l1.rpc.xrebalance(**ask, label='again')
    assert res['status'] == 'skipped', res
    assert res['label'] == 'again', res
    assert res['stop_reason'].startswith(
        'skipped: the same request reported nothing more to explore'), res
    assert res['rounds_run'] == 0, res
    assert res['more_to_explore_now'] is False, res
    assert res['delivered_msat'] == 0, res
    assert res['summary']['rounds'] == 0, res
    assert res['summary']['parts'] == 0, res
    l1.daemon.wait_for_log(
        r"req again: finished after 0 round\(s\): skipped: the same request")

    # A dryrun is planned, and so is a request that asks for it.
    res = l1.rpc.xrebalance(**ask, dryrun=True)
    assert res['routes'] == [], res
    res = l1.rpc.xrebalance(**ask, repeat_wait=0, label='forced')
    assert res['status'] == 'executed', res
    assert res['rounds_run'] == 1, res

    # A request that differs is planned once and has its own entry;
    # the first request's entry stays.
    other = dict(ask, amount_msat=90_000)
    assert l1.rpc.xrebalance(**other)['status'] == 'executed'
    assert l1.rpc.xrebalance(**other)['status'] == 'skipped'
    assert l1.rpc.xrebalance(**ask)['status'] == 'skipped'
    stats = l1.rpc.call('xrebalance-stats')
    assert stats['options']['repeat_wait'] == 1800, stats
    assert stats['repeats'] == {'remembered': 2, 'skipped': 3}, stats

    # The source pays away 2% of its capacity: the request is planned
    # again, and remembered with the new balance.
    before = source()
    assert before['total_msat'] == 1_000_000_000, before
    l1.pay(l2, 20_000_000)
    wait_for(lambda: source()['htlcs'] == []
             and source()['spendable_msat']
             <= before['spendable_msat'] - 20_000_000)
    res = l1.rpc.xrebalance(**ask, label='moved')
    assert res['status'] == 'executed', res
    assert l1.rpc.xrebalance(**ask)['status'] == 'skipped'

    # With the option at 0 nothing is skipped.
    l1.rpc.setconfig('xrebalance-repeat-wait', 0)
    assert l1.rpc.xrebalance(**ask)['status'] == 'executed'
    assert l1.rpc.xrebalance(**ask)['status'] == 'executed'


def test_limits_across_rounds(node_factory, bitcoind, plugin_opts):
    """A per-target limit is one pot across the rounds: an ask far
    beyond a source's cap stops once the cap is exhausted, instead
    of drawing up to the cap afresh every round.
    """
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True,
        opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)

    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))

    # The corridor carries ~1G msat, so the cap (600M) binds before
    # liquidity does, and the ask (2G) leaves plenty of remainder to
    # tempt later rounds into drawing on the source again.
    cap = 600_000_000
    res = l1.rpc.xrebalance(sources=[{'scid': src, 'max_msat': cap}],
                            destinations=[scid_fill],
                            amount_msat=2_000_000_000,
                            maxfee_msat=100_000,
                            maxrounds=5, label='capped')
    assert res['status'] == 'executed', res
    # Default response is brief: totals and summary, no round detail.
    assert 'rounds' not in res, res
    assert res['summary']['parts_complete'] >= 1, res
    # The cap-exhausted stop takes at least one extra round to see.
    assert 2 <= res['rounds_run'] <= 5, res
    # Something substantial moved...
    assert res['delivered_msat'] >= 400_000_000, res
    # ...but what crossed the source over ALL rounds (delivered plus
    # fees) stays within the cap, to routing granularity (askrene's
    # MCF quantizes in ~amount/1000 units per round).
    slop = 2_000_000_000 // 1000
    assert res['delivered_msat'] + res['fee_msat'] <= cap + slop, res


def test_fence_covers_spliced_channel(node_factory, bitcoind, plugin_opts):
    """A channel awaiting splice lock-in cannot be named in a request,
    but askrene still knows it.  With a direct l1 -> l3 channel in that
    state, the cheapest way to the fill channel's mirror is through it;
    the plan must leave through the named source instead."""
    l1, l2, l3 = node_factory.line_graph(
        3, wait_for_announce=True, opts=[plugin_opts, {}, {}])
    scid_fill, _ = l3.fundchannel(l1, announce_channel=False)
    scid_direct, _ = l1.fundchannel(l3, announce_channel=True)
    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']
    wait_for(lambda: 'remote' in only_one(
        [c for c in l1.rpc.listpeerchannels(l3.info['id'])['channels']
         if c['short_channel_id'] == scid_fill]).get('updates', {}))

    def direct():
        return only_one([c for c in l1.rpc.listpeerchannels(l3.info['id'])['channels']
                         if c['short_channel_id'] == scid_direct])

    # Splice into the direct channel and leave the splice unconfirmed.
    l1.fundwallet(1_000_000)
    l1.rpc.splicein(direct()['channel_id'], 200_000)
    wait_for(lambda: direct()['state'] == 'CHANNELD_AWAITING_SPLICE')

    res = l1.rpc.xrebalance(sources=[src], destinations=[scid_fill],
                            amount_msat=100000, maxfee_msat=5000,
                            dryrun=True)
    assert res['status'] == 'planned', res
    assert res['routes'] != [], res
    for route in res['routes']:
        first = route['path'][0]['short_channel_id_dir']
        assert first.startswith(src), res
        assert not first.startswith(scid_direct), res


def test_source_bound_leaves_room_for_part_extras(node_factory, bitcoind,
                                                  plugin_opts):
    """askrene packs a source in flow units (about a thousandth of the
    ask) up to the bound it sees.  Its refine stage then reserves, per
    part, the delivered amount plus downstream fees plus a
    commitment-fee extra on channels this node opened, against the
    same bound, and when a part came up short of its flow it grows the
    others into the room it finds.  A bound that is a whole number of
    units leaves no room for the extras: every part on the source is
    over capacity, refine logs one BROKEN line per part per pass, and
    the solve repeats.  The planner writes each source bound one msat
    short of a unit multiple, so a whole unit is left for them, and
    takes the units the packing can lose off the clamp so the top rung
    stays feasible.

    l1 -> l2 is the only source (l1 opened it).  l2 -> l3 and
    l2 -> l4 -> l3 are each too thin for the ask alone, so the solve
    splits into two parts through the source.  l2 -> l3 carries an
    htlc_max just over a unit multiple and under l3's fee on the part,
    so the flow builder fills it to the unit, refine shortens that part
    by the fee and grows the other: the path on which the source bound
    is checked.  The fee budget sits close over the fees, so the room
    it leaves on the source is no cover for the extras (645_000 msat a
    part at the regtest feerate).
    """
    l1, l2, l3, l4 = node_factory.get_nodes(
        4, opts=[plugin_opts, {}, {'fee-base': 0, 'fee-per-satoshi': 100}, {}])
    node_factory.join_nodes([l1, l2], fundamount=5_000_000,
                            wait_for_announce=True)
    node_factory.join_nodes([l2, l4], fundamount=3_000_000,
                            wait_for_announce=True)
    scid23, _ = l2.fundchannel(l3, 3_000_000, wait_for_active=True)
    scid43, _ = l4.fundchannel(l3, 3_000_000, wait_for_active=True)
    scid_fill, _ = l3.fundchannel(l1, 5_000_000, announce_channel=False)
    bitcoind.generate_block(6)
    scid24 = only_one(
        l2.rpc.listpeerchannels(l4.info['id'])['channels'])['short_channel_id']
    for scid in (scid23, scid43, scid24):
        wait_for(lambda: len(l1.rpc.listchannels(scid)['channels']) == 2)

    # The cap less the fee budget is 4 G, a whole number of flow units
    # of 4 M; the clamp takes the budget and 2n + 1 = 3 units off it.
    fee = 600_000
    cap = 4_000_000_000 + fee
    effective = cap - fee - 3 * -(-(cap - fee) // 1000)
    unit = -(-effective // 1000)
    htlc_max = 376 * unit + 100_000
    l2.rpc.setchannel(scid23, htlcmax=htlc_max)
    wait_for(lambda: only_one([
        h for h in l1.rpc.listchannels(scid23)['channels']
        if h['source'] == l2.info['id']])['htlc_maximum_msat'] == htlc_max)
    wait_for(lambda: 'remote' in only_one(
        l1.rpc.listpeerchannels(l3.info['id'])['channels']).get('updates', {}))
    src = only_one(
        l1.rpc.listpeerchannels(l2.info['id'])['channels'])['short_channel_id']

    res = l1.rpc.xrebalance(sources=[{'scid': src, 'max_msat': cap}],
                            destinations=[scid_fill],
                            amount_msat=cap, maxfee_msat=fee, dryrun=True)
    assert res['status'] == 'planned', res
    # Every part fit its bound in refine: no overshoot was logged
    # (pyln also fails the test on any BROKEN line at teardown).
    assert not l1.daemon.is_in_log(
        r'increase_flows: flow .* more than the path')
    # The top rung routes at the clamped amount (no ladder descent).
    assert res['effective_amount_msat'] == effective, res
    assert l1.daemon.is_in_log(r'1 source bound\(s\) written for the')
    assert len(res['routes']) == 2, res
    # The l2 -> l3 part was shortened under its packed units and the
    # other grew to the full amount, within the bound.
    short = only_one([r for r in res['routes']
                      if r['path'][1]['short_channel_id_dir'].startswith(scid23 + '/')])
    assert short['path'][-1]['amount_out_msat'] < 376 * unit, short
    assert res['delivered_msat'] == effective, res
    crossing = sum(r['path'][0]['amount_in_msat'] for r in res['routes'])
    assert crossing <= cap, (crossing, res)

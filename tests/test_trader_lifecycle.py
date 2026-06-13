"""
End-to-end LiveTrader behaviour with mocked brokers:
  - multi-account entry fan-out driven by execution (Kotak) accounts
  - broker-side SL placed after each fill
  - software trail exit cancels the resting SL and places a market exit
  - broker SL fill detected as a close
  - failed exits are retried
  - circuit breaker force-exits everything
"""
import pytest

from backend import config
from backend.trader import LiveTrader
from backend.fyers_client import ORDER_TYPE_MARKET, ORDER_TYPE_SL_M

PICK = {
    'ns_symbol': 'SBIN', 'fyers_symbol': 'NSE:SBIN-EQ', 'direction': 'LONG',
    'gap_pct': -0.5, 'prev_close': 100.0, 'entry': 100.0, 'atr': 1.0,
    'init_sl': 96.0, 'trail_sl': 96.0, 'watermark': 100.0, 'qty': 1000,
}
SYM = PICK['fyers_symbol']


@pytest.fixture
def trader_env(monkeypatch, make_pool):
    """Trader wired to a 2-account pool, with scan_picks stubbed to one pick."""
    pool = make_pool(['u1', 'u2'])
    monkeypatch.setattr('backend.trader.get_pool', lambda: pool)
    monkeypatch.setattr('backend.trader.scan_picks', lambda: [dict(PICK)])
    tr = LiveTrader()
    return tr, pool


def _fill_all_entries(tr, pool, price=100.0):
    for u, ex in pool.execs.items():
        for p in ex.placements('GFLT_ENTRY'):
            ex.fill(p['oid'], price)
    tr.poll_open_positions()


def test_entry_fans_out_to_all_trading_accounts(trader_env):
    tr, pool = trader_env
    tr.force_scan()
    assert SYM in tr.positions
    legs = tr.positions[SYM]['legs']
    assert set(legs.keys()) == {'u1', 'u2'}
    for u, ex in pool.execs.items():
        assert len(ex.placements('GFLT_ENTRY')) == 1
        # qty = 20000*5 // 100 = 1000
        assert ex.placements('GFLT_ENTRY')[0]['qty'] == 1000
    assert len(tr.pending_entries) == 2


def test_fill_places_broker_sl(trader_env):
    tr, pool = trader_env
    tr.force_scan()
    _fill_all_entries(tr, pool, price=100.0)
    for u, ex in pool.execs.items():
        leg = tr.positions[SYM]['legs'][u]
        assert leg['status'] == 'OPEN'
        assert leg['entry_fill'] == 100.0
        # A broker SL-M backstop must have been placed at init_sl (96.0)
        sl = ex.placements('GFLT_SL')
        assert len(sl) == 1
        assert sl[0]['order_type'] == ORDER_TYPE_SL_M
        assert sl[0]['stop_price'] == 96.0
        assert leg['sl_order_id'] == sl[0]['oid']


def test_trail_exit_cancels_sl_then_market_exit(trader_env):
    tr, pool = trader_env
    tr.force_scan()
    _fill_all_entries(tr, pool, price=100.0)

    # Tick below the trail SL (96.0) but within the sane-tick band → EXIT
    tr.on_tick([{'symbol': SYM, 'ltp': 95.9}])

    for u, ex in pool.execs.items():
        leg = tr.positions[SYM]['legs'][u]
        assert leg['status'] == 'CLOSING'
        # The resting broker SL was cancelled before the market exit
        sl_oid = ex.placements('GFLT_SL')[0]['oid']
        assert sl_oid in ex.cancelled
        # A market exit order was placed
        ex_exit = ex.placements('GFLT_EXIT')
        assert len(ex_exit) == 1
        assert ex_exit[0]['order_type'] == ORDER_TYPE_MARKET

    # Fill the exits → positions close, P&L recorded (a loss here)
    for u, ex in pool.execs.items():
        for p in ex.placements('GFLT_EXIT'):
            ex.fill(p['oid'], 95.9)
    tr.poll_open_positions()
    assert SYM not in tr.positions
    assert tr.session_pnl['u1'] < 0
    assert len(tr.closed_today['u1']) == 1
    assert tr.closed_today['u1'][0]['exit_reason'] == 'SL_HIT'


def test_broker_sl_fill_detected_as_close(trader_env):
    tr, pool = trader_env
    tr.force_scan()
    _fill_all_entries(tr, pool, price=100.0)

    # Simulate the broker SL itself triggering (process was "down", no software exit)
    for u, ex in pool.execs.items():
        sl_oid = tr.positions[SYM]['legs'][u]['sl_order_id']
        ex.fill(sl_oid, 96.0)
    tr.poll_open_positions()

    assert SYM not in tr.positions
    for u in ('u1', 'u2'):
        assert tr.closed_today[u][0]['exit_reason'] == 'BROKER_SL'


def test_failed_exit_is_retried(trader_env):
    tr, pool = trader_env
    tr.force_scan()
    _fill_all_entries(tr, pool, price=100.0)

    # Make exit placement fail on u1 only
    pool.execs['u1'].fail_tags.add('GFLT_EXIT')
    with tr._lock:
        tr._place_exit_orders(SYM, reason='SL_HIT')

    leg1 = tr.positions[SYM]['legs']['u1']
    assert leg1['status'] == 'OPEN'            # still open — placement failed
    assert leg1['exit_requested'] == 'SL_HIT'  # queued for retry
    assert leg1['exit_attempts'] == 1

    # Recover and let the poll loop retry
    pool.execs['u1'].fail_tags.clear()
    tr.poll_open_positions()
    assert tr.positions[SYM]['legs']['u1']['status'] == 'CLOSING'


def test_circuit_breaker_force_exits(trader_env):
    tr, pool = trader_env
    tr.force_scan()
    _fill_all_entries(tr, pool, price=100.0)

    # Push aggregate realised P&L below the breaker threshold
    tr.session_pnl['u1'] = config.CIRCUIT_BREAKER_RS - 1
    tr._check_circuit_breaker()

    assert tr.breaker_tripped is True
    assert tr.state == 'STOPPED'
    # Every open leg should now be closing (exit orders placed)
    for u, ex in pool.execs.items():
        assert len(ex.placements('GFLT_EXIT')) == 1

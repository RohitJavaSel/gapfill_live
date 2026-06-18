"""
Phase 2.2 — partial-fill policy tests.

Drives LiveTrader's fill handlers with a fake execution client that supports
partial fills (filled_qty), get_order_status, the new `validity` param, and a
script for successive IOC-market fills. conftest.py's FakeExec is intentionally
left untouched (it predates partial-fill support), so we define a richer fake here.

Runs under pytest (CI) and standalone (pytest not installed locally):
    ../<venv>/Scripts/python.exe tests/test_partial_fills.py
"""
from __future__ import annotations

import logging
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# stub broker SDKs (as conftest does) so backend imports without the real packages
import types as _t
if 'pyotp' not in sys.modules:
    _po = _t.ModuleType('pyotp'); _po.TOTP = lambda *a, **k: _t.SimpleNamespace(now=lambda: '123456')
    sys.modules['pyotp'] = _po
if 'fyers_apiv3' not in sys.modules:
    _fa = _t.ModuleType('fyers_apiv3'); _fm = _t.ModuleType('fyers_apiv3.fyersModel')
    _fm.FyersModel = type('F', (), {'__init__': lambda s, **k: None})
    _fm.SessionModel = type('S', (), {'__init__': lambda s, **k: None})
    _fa.fyersModel = _fm
    _ws = _t.ModuleType('fyers_apiv3.FyersWebsocket'); _dws = _t.ModuleType('fyers_apiv3.FyersWebsocket.data_ws')
    _dws.FyersDataSocket = type('D', (), {'__init__': lambda s, **k: None})
    _ws.data_ws = _dws
    sys.modules.update({'fyers_apiv3': _fa, 'fyers_apiv3.fyersModel': _fm,
                        'fyers_apiv3.FyersWebsocket': _ws, 'fyers_apiv3.FyersWebsocket.data_ws': _dws})

from backend import config, trader as trader_mod
from backend.trader import LiveTrader
from backend.fyers_client import ORDER_TYPE_MARKET, SIDE_SELL

config.LIVE_STATE_FILE = Path(tempfile.gettempdir()) / f"pf_state_{uuid.uuid4().hex}.json"
SYM = 'NSE:SBIN-EQ'


# ── rich fake execution client ────────────────────────────────────────────────
class PartialExec:
    def __init__(self):
        self.orders = {}        # oid -> {id,status,tradedPrice,filled_qty,symbol}
        self.placed = []        # every place_order (incl validity)
        self.cancelled = []
        self._n = 0
        self.ioc_script = []    # successive (filled_qty, price) for IOC placements

    def is_authenticated(self):
        return True

    def place_order(self, symbol, qty, side, order_type,
                    stop_price=0, limit_price=0, tag='', validity='DAY'):
        self._n += 1
        oid = f"O{self._n}"
        self.placed.append({'oid': oid, 'symbol': symbol, 'qty': qty, 'side': side,
                            'order_type': order_type, 'tag': tag, 'validity': validity})
        rec = {'id': oid, 'status': 6, 'tradedPrice': 0.0, 'filled_qty': 0, 'symbol': symbol}
        if validity == 'IOC' and self.ioc_script:
            f, p = self.ioc_script.pop(0)
            rec.update(status=(2 if f >= qty else 5), filled_qty=f, tradedPrice=p)
        self.orders[oid] = rec
        return oid

    def cancel_order(self, oid):
        self.cancelled.append(str(oid))
        if str(oid) in self.orders and self.orders[str(oid)]['status'] == 6:
            self.orders[str(oid)]['status'] = 5
        return True

    def modify_order(self, **k):
        return True

    def get_orderbook(self):
        return [dict(o) for o in self.orders.values()]

    def get_order_status(self, oid):
        o = self.orders.get(str(oid))
        return dict(o) if o else None

    def set(self, oid, status, filled_qty, price, symbol='SBIN-EQ'):
        self.orders[str(oid)] = {'id': str(oid), 'status': status, 'filled_qty': filled_qty,
                                 'tradedPrice': price, 'symbol': symbol}

    def ioc_placements(self):
        return [p for p in self.placed if p['validity'] == 'IOC']


class _Pool:
    def __init__(self, ex):
        self._ex = ex
        self._data = _t.SimpleNamespace(is_authenticated=lambda: True,
                                        force_resubscribe=lambda: None,
                                        subscribe_symbols=lambda s: None)

    def get_execution_client(self, username=None):
        return self._ex

    def get_data_client(self):
        return self._data

    def get_trading_accounts(self):
        return [({'username': 'DEFAULT'}, self._ex)]

    def can_trade(self):
        return True


def _new_trader(ex):
    trader_mod.get_pool = lambda: _Pool(ex)
    t = LiveTrader()
    t.positions = {}
    t.pending_entries = {}
    return t


def _entry_leg(qty, oid):
    return {'username': 'DEFAULT', 'label': 'ACCOUNT', 'qty': qty, 'status': 'PENDING_ENTRY',
            'entry_order_id': oid, 'entry_fill': None, 'sl_order_id': None, 'exit_order_id': None,
            'exit_reason': None, 'cost_buy': 0.0, 'unrealized': 0.0,
            'ordered_qty': qty, 'filled_qty': 0, 'avg_fill_price': None,
            'partial_fill_count': 0, 'first_fill_at': None, 'last_fill_at': None,
            'partial_started_at': None}


def _entry_pos(qty, oid, sym=SYM):
    return {'ns_symbol': sym.replace('NSE:', '').replace('-EQ', ''), 'fyers_symbol': sym,
            'direction': 'LONG', 'atr': 1.0, 'init_sl': 0.0, 'trail_sl': 0.0,
            'entry': 100.0, 'last_price': 100.0, 'gap_pct': -0.5, 'opened_at': '2026-06-18T09:15:00',
            'legs': {'DEFAULT': _entry_leg(qty, oid)}}


def _setup_entry(t, ex, qty=100, oid='E1', sym=SYM):
    t.positions[sym] = _entry_pos(qty, oid, sym)
    t.pending_entries[oid] = {'username': 'DEFAULT', 'fyers_symbol': sym, 'qty': qty,
                              'side': 1, 'last_limit_price': 100.0,
                              'last_modify_time': time.time(), 'created_at': time.time()}
    ex.set(oid, 6, 0, 0.0)
    return t.positions[sym]['legs']['DEFAULT']


def _open_pos_with_order(t, ex, kind, qty=100, oid='SL1', sym=SYM):
    """kind='SL' (OPEN leg + resting sl_order_id) or 'EXIT' (CLOSING leg + exit_order_id)."""
    leg = _entry_leg(qty, 'E0')
    leg.update(status=('OPEN' if kind == 'SL' else 'CLOSING'),
               entry_fill=100.0, cost_buy=2.0, filled_qty=qty)
    if kind == 'SL':
        leg['sl_order_id'] = oid
    else:
        leg['exit_order_id'] = oid; leg['exit_reason'] = 'FORCE_EXIT_1525'
    t.positions[sym] = {'ns_symbol': 'SBIN', 'fyers_symbol': sym, 'direction': 'LONG',
                        'atr': 1.0, 'init_sl': 96.0, 'trail_sl': 96.0, 'entry': 100.0,
                        'last_price': 95.0, 'gap_pct': -0.5, 'opened_at': '2026-06-18T09:15:00',
                        'legs': {'DEFAULT': leg}}
    return leg


# ── tests ───────────────────────────────────────────────────────────────────
def test_1_entry_immediate_full_fill():
    ex = PartialExec(); t = _new_trader(ex)
    leg = _setup_entry(t, ex, qty=100, oid='E1')
    ex.set('E1', 2, 100, 100.5)                       # FULLY TRADED
    t._check_pending_fills()
    assert leg['status'] == 'OPEN'
    assert leg['filled_qty'] == 100 == leg['ordered_qty']
    assert leg['partial_fill_count'] == 0             # clean full fill → no partials
    assert leg['avg_fill_price'] == 100.5
    assert 'E1' not in t.pending_entries


def test_2_entry_partial_then_timeout_accepts_partial():
    ex = PartialExec(); t = _new_trader(ex)
    leg = _setup_entry(t, ex, qty=100, oid='E1')
    ex.set('E1', 6, 60, 100.5)                        # 60% filled, still working
    t._check_pending_fills()
    assert leg['status'] == 'PARTIAL_FILL' and leg['filled_qty'] == 60
    leg['partial_started_at'] = time.time() - (config.PARTIAL_FILL_TIMEOUT_SECS + 1)
    t._check_entry_partial_timeouts()
    assert 'E1' in ex.cancelled                       # pending qty cancelled
    assert leg['status'] == 'OPEN'
    assert leg['ordered_qty'] == 60 and leg['qty'] == 60   # accept the partial as the position
    assert leg['entry_fill'] == 100.5


def test_3_entry_multi_partial_then_full_weighted_avg():
    ex = PartialExec(); t = _new_trader(ex)
    leg = _setup_entry(t, ex, qty=100, oid='E1')
    ex.set('E1', 6, 40, 100.0); t._check_pending_fills()      # cumulative VWAP 100.0
    ex.set('E1', 6, 70, 100.5); t._check_pending_fills()      # cumulative VWAP 100.5
    ex.set('E1', 2, 100, 101.0); t._check_pending_fills()     # completing fill, VWAP 101.0
    assert leg['status'] == 'OPEN'
    assert leg['partial_fill_count'] == 3
    assert leg['avg_fill_price'] == 101.0             # broker cumulative VWAP
    assert leg['filled_qty'] == 100


def test_4_sl_partial_then_ioc_fills_full():
    ex = PartialExec(); t = _new_trader(ex)
    leg = _open_pos_with_order(t, ex, 'SL', qty=100, oid='SL1')
    ex.set('SL1', 6, 80, 95.0)                        # SL triggered, 80 filled, 20 resting
    ex.ioc_script = [(20, 94.5)]                       # IOC fills the remaining 20
    t._check_broker_sl_fills()
    assert 'SL1' in ex.cancelled
    iocs = ex.ioc_placements()
    assert len(iocs) == 1 and iocs[0]['order_type'] == ORDER_TYPE_MARKET
    assert iocs[0]['validity'] == 'IOC' and iocs[0]['side'] == SIDE_SELL
    assert SYM not in t.positions                      # fully closed → position removed
    closed = t.closed_today.get('DEFAULT', [])
    assert closed and closed[-1]['qty'] == 100


def test_5_sl_partial_ioc_partial_then_retry_fills():
    ex = PartialExec(); t = _new_trader(ex)
    leg = _open_pos_with_order(t, ex, 'SL', qty=100, oid='SL1')
    ex.set('SL1', 6, 80, 95.0)
    ex.ioc_script = [(12, 94.0), (8, 93.8)]            # IOC#1 fills 12 of 20, IOC#2 fills 8
    t._check_broker_sl_fills()
    assert len(ex.ioc_placements()) == 2               # one retry
    assert SYM not in t.positions                      # fully closed after retry
    assert t.closed_today['DEFAULT'][-1]['qty'] == 100


def test_6_sl_both_ioc_partial_leaves_residual_critical():
    ex = PartialExec(); t = _new_trader(ex)
    leg = _open_pos_with_order(t, ex, 'SL', qty=100, oid='SL1')
    ex.set('SL1', 6, 80, 95.0)
    ex.ioc_script = [(12, 94.0), (5, 93.0)]            # 80+12+5 = 97 → residual 3
    crit = _CritCapture()
    logging.getLogger('backend.trader').addHandler(crit)
    try:
        t._check_broker_sl_fills()
    finally:
        logging.getLogger('backend.trader').removeHandler(crit)
    assert len(ex.ioc_placements()) == 2               # retry once, then stop (no infinite loop)
    leg = t.positions[SYM]['legs']['DEFAULT']
    assert leg['status'] == 'PARTIAL_FILL_EXIT'
    assert leg['qty'] == 3                              # residual visible for manual handling
    assert crit.fired, "expected a CRITICAL alert"


def test_7_force_exit_partial_same_flow_as_sl():
    ex = PartialExec(); t = _new_trader(ex)
    leg = _open_pos_with_order(t, ex, 'EXIT', qty=100, oid='X1')
    ex.set('X1', 6, 80, 95.0)
    ex.ioc_script = [(20, 94.5)]
    t._check_exit_fills()
    assert 'X1' in ex.cancelled
    iocs = ex.ioc_placements()
    assert len(iocs) == 1 and iocs[0]['validity'] == 'IOC'
    assert SYM not in t.positions


def test_8_concurrent_partial_under_reentrant_lock():
    ex = PartialExec(); t = _new_trader(ex)
    _open_pos_with_order(t, ex, 'EXIT', qty=100, oid='X1')
    ex.set('X1', 6, 80, 95.0); ex.ioc_script = [(20, 94.5)]
    with t._lock:                                      # simulate cancel/handling in flight
        t._check_exit_fills()                          # RLock is reentrant → no deadlock
    assert SYM not in t.positions


def test_9_partial_fill_survives_state_roundtrip():
    ex = PartialExec(); t = _new_trader(ex)
    leg = _setup_entry(t, ex, qty=100, oid='E1')
    ex.set('E1', 6, 60, 100.5); t._check_pending_fills()
    assert leg['status'] == 'PARTIAL_FILL'
    t._save_state()
    t2 = LiveTrader()                                  # fresh instance loads the JSON
    rl = t2.positions[SYM]['legs']['DEFAULT']
    assert rl['status'] == 'PARTIAL_FILL'
    assert rl['filled_qty'] == 60 and rl['ordered_qty'] == 100
    assert rl['avg_fill_price'] == 100.5 and rl['partial_started_at']


def test_10_legacy_leg_without_partial_fields():
    ex = PartialExec(); t = _new_trader(ex)
    # a leg as written by pre-2.2 code: no ordered_qty/filled_qty/... keys
    legacy = {'username': 'DEFAULT', 'label': 'ACCOUNT', 'qty': 100,
              'status': 'PENDING_ENTRY', 'entry_order_id': 'E1', 'entry_fill': None,
              'sl_order_id': None, 'exit_order_id': None, 'cost_buy': 0.0}
    t.positions[SYM] = {'ns_symbol': 'SBIN', 'fyers_symbol': SYM, 'direction': 'LONG',
                        'atr': 1.0, 'entry': 100.0, 'last_price': 100.0,
                        'legs': {'DEFAULT': legacy}}
    t.pending_entries['E1'] = {'username': 'DEFAULT', 'fyers_symbol': SYM, 'qty': 100,
                               'side': 1, 'last_modify_time': time.time(), 'created_at': time.time()}
    ex.set('E1', 2, 100, 100.5)
    t._check_pending_fills()                           # must not KeyError on missing fields
    assert legacy['status'] == 'OPEN' and legacy['filled_qty'] == 100


def test_11_multiple_legs_partial_independently():
    ex = PartialExec(); t = _new_trader(ex)
    l1 = _setup_entry(t, ex, qty=100, oid='E1', sym='NSE:SBIN-EQ')
    l2 = _setup_entry(t, ex, qty=200, oid='E2', sym='NSE:TCS-EQ')
    ex.set('E1', 6, 40, 100.0)
    ex.set('E2', 6, 150, 3000.0)
    t._check_pending_fills()
    assert l1['status'] == 'PARTIAL_FILL' and l1['filled_qty'] == 40
    assert l2['status'] == 'PARTIAL_FILL' and l2['filled_qty'] == 150


def test_12_partial_leg_reconciliation_contract():
    """Forward-compatible contract (no import of Phase 2.1): a PARTIAL_FILL leg
    advertises ordered_qty != filled_qty. A future reconciler MUST treat
    status=='PARTIAL_FILL' as intentional partial state and NOT flag QTY_MISMATCH."""
    ex = PartialExec(); t = _new_trader(ex)
    leg = _setup_entry(t, ex, qty=100, oid='E1')
    ex.set('E1', 6, 60, 100.5); t._check_pending_fills()
    assert leg['status'] == 'PARTIAL_FILL'
    assert leg['ordered_qty'] != leg['filled_qty']     # the signal: 100 vs 60
    assert leg['filled_qty'] < leg['ordered_qty']


# ── log capture + runner ──────────────────────────────────────────────────────
class _CritCapture(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.CRITICAL); self.fired = False
    def emit(self, record):
        if record.levelno >= logging.CRITICAL:
            self.fired = True


def _main():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_') and callable(v)]
    fails = 0
    for fn in tests:
        try:
            fn(); print(f"PASS  {fn.__name__}")
        except AssertionError as e:
            fails += 1; print(f"FAIL  {fn.__name__}: {e}")
        except Exception as e:  # noqa: BLE001
            fails += 1
            import traceback; traceback.print_exc(); print(f"ERROR {fn.__name__}: {type(e).__name__}: {e}")
    try:
        config.LIVE_STATE_FILE.unlink()
    except OSError:
        pass
    print(f"\n{len(tests) - fails}/{len(tests)} passed")
    return 1 if fails else 0


if __name__ == "__main__":
    raise SystemExit(_main())

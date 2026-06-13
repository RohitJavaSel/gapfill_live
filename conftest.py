"""
Pytest bootstrap: stub the external broker SDKs (fyers_apiv3, pyotp) so the
backend imports cleanly in CI / on a dev box without the real packages, and
expose reusable fakes for the trading engine tests.
"""
import sys
import types

import pytest


# ── Stub fyers_apiv3 (REST + WebSocket) ─────────────────────────────────────
def _install_fyers_stub():
    if 'fyers_apiv3' in sys.modules:
        return
    fa = types.ModuleType('fyers_apiv3')
    fm = types.ModuleType('fyers_apiv3.fyersModel')

    class SessionModel:
        def __init__(self, **kw): pass
        def set_token(self, *a, **k): pass
        def generate_token(self): return {'s': 'ok', 'access_token': 'tok'}
        def generate_authcode(self): return 'http://login'

    class FyersModel:
        def __init__(self, **kw): pass

    fm.SessionModel = SessionModel
    fm.FyersModel = FyersModel
    fa.fyersModel = fm

    ws = types.ModuleType('fyers_apiv3.FyersWebsocket')
    dws = types.ModuleType('fyers_apiv3.FyersWebsocket.data_ws')

    class FyersDataSocket:
        def __init__(self, **kw): pass
        def connect(self): pass
        def keep_running(self): pass
        def subscribe(self, **kw): pass
        def close_connection(self): pass

    dws.FyersDataSocket = FyersDataSocket
    ws.data_ws = dws

    sys.modules['fyers_apiv3'] = fa
    sys.modules['fyers_apiv3.fyersModel'] = fm
    sys.modules['fyers_apiv3.FyersWebsocket'] = ws
    sys.modules['fyers_apiv3.FyersWebsocket.data_ws'] = dws


def _install_pyotp_stub():
    if 'pyotp' in sys.modules:
        return
    po = types.ModuleType('pyotp')

    class TOTP:
        def __init__(self, key): self.key = key
        def now(self): return '123456'

    po.TOTP = TOTP
    sys.modules['pyotp'] = po


_install_fyers_stub()
_install_pyotp_stub()


# ── Redirect config file paths to a temp dir per test ───────────────────────
@pytest.fixture(autouse=True)
def _tmp_state(tmp_path, monkeypatch):
    from backend import config
    monkeypatch.setattr(config, 'LIVE_STATE_FILE', tmp_path / 'live_state.json')
    monkeypatch.setattr(config, 'TRADES_DIR', tmp_path)
    yield


# ── Reusable fakes ──────────────────────────────────────────────────────────
class FakeExec:
    """Stands in for a KotakClient (execution). Records placements, lets tests
    drive fills/cancels."""
    def __init__(self, name='X', authenticated=True):
        self.name = name          # makes order ids globally unique (like a real broker)
        self.authenticated = authenticated
        self.orders = {}          # oid -> {id,status,tradedPrice,symbol}
        self.placed = []          # every place_order call
        self.cancelled = []       # cancelled order ids
        self._n = 0
        self.fail_tags = set()    # tags for which place_order returns None

    def is_authenticated(self):
        return self.authenticated

    def place_order(self, symbol, qty, side, order_type,
                    stop_price=0, limit_price=0, tag=''):
        if tag in self.fail_tags:
            self.placed.append({'oid': None, 'symbol': symbol, 'qty': qty,
                                 'side': side, 'order_type': order_type,
                                 'stop_price': stop_price, 'tag': tag})
            return None
        self._n += 1
        oid = f"{self.name}-{tag or 'O'}-{self._n}"
        self.orders[oid] = {'id': oid, 'status': 6, 'tradedPrice': 0,
                            'symbol': symbol}
        self.placed.append({'oid': oid, 'symbol': symbol, 'qty': qty,
                            'side': side, 'order_type': order_type,
                            'stop_price': stop_price, 'tag': tag})
        return oid

    def cancel_order(self, oid):
        self.cancelled.append(oid)
        if oid in self.orders:
            self.orders[oid]['status'] = 1
        return True

    def get_orderbook(self):
        return list(self.orders.values())

    def fill(self, oid, price):
        self.orders[oid]['status'] = 2
        self.orders[oid]['tradedPrice'] = price

    def placements(self, tag):
        return [p for p in self.placed if p['tag'] == tag and p['oid']]


class FakeData:
    """Stands in for the shared Fyers data client (WS only here)."""
    def __init__(self):
        self.subscribed = []
    def is_authenticated(self): return True
    def subscribe_symbols(self, syms): self.subscribed.extend(syms)
    def start_ws(self, syms, on_tick): pass
    def stop_ws(self): pass


class FakePool:
    def __init__(self, accounts, execs, data):
        self.accounts = accounts        # list of account dicts
        self.execs = execs              # username -> FakeExec
        self.data = data                # FakeData or None

    def get_execution_client(self, username=None):
        if username:
            return self.execs.get(username)
        return list(self.execs.values())[0] if self.execs else None

    def get_data_client(self):
        return self.data

    def get_trading_accounts(self):
        return [(a, self.execs[a['username']]) for a in self.accounts
                if self.execs.get(a['username']) and
                self.execs[a['username']].is_authenticated()]

    def has_data(self):
        return self.data is not None

    def can_trade(self):
        return self.has_data() and len(self.get_trading_accounts()) > 0

    def has_any_authenticated(self):
        return self.has_data()

    def get_accounts_masked(self):
        return [{'username': a['username'], 'label': a.get('label', a['username'])}
                for a in self.accounts]


@pytest.fixture
def make_pool():
    def _make(usernames, data=True):
        accounts = [{'username': u, 'label': u, 'enabled': True,
                     'margin_per_stock': 20000, 'leverage': 5} for u in usernames]
        execs = {u: FakeExec(name=u) for u in usernames}
        return FakePool(accounts, execs, FakeData() if data else None)
    return _make

"""Auto-mode gating: only logs in + arms once per trading day, at/after the
configured time, and only when auto mode is on."""
import backend.trader as trader_mod
from backend import config
from backend.trader import LiveTrader


class _AutoPool:
    """Records login/arm calls; reports ready-to-trade."""
    def __init__(self):
        self.fyers_logins = 0
        self.kotak_logins = 0
        self.data = object()
    def login_all(self): self.fyers_logins += 1
    def login_kotak_all(self): self.kotak_logins += 1
    def get_data_client(self): return None        # skip warehouse refresh in test
    def can_trade(self): return True
    def has_data(self): return True
    def get_trading_accounts(self): return [({'username': 'k1'}, object())]


def _patch(monkeypatch, pool, hhmm, trading_day=True):
    monkeypatch.setattr(trader_mod, 'get_pool', lambda: pool)
    monkeypatch.setattr(trader_mod, '_hhmm', lambda: hhmm)
    monkeypatch.setattr(trader_mod, '_is_trading_day', lambda: trading_day)


def test_auto_off_does_nothing(monkeypatch):
    pool = _AutoPool()
    _patch(monkeypatch, pool, hhmm=1000)
    tr = LiveTrader()
    tr.auto_mode = False
    tr.auto_tick()
    assert pool.fyers_logins == 0 and pool.kotak_logins == 0


def test_auto_waits_until_login_time(monkeypatch):
    pool = _AutoPool()
    _patch(monkeypatch, pool, hhmm=config.AUTO_LOGIN_HHMM - 1)  # before 9:00
    tr = LiveTrader()
    tr.set_auto_mode(True)
    tr.auto_tick()
    assert pool.fyers_logins == 0


def test_auto_logs_in_and_arms_once(monkeypatch):
    pool = _AutoPool()
    _patch(monkeypatch, pool, hhmm=config.AUTO_LOGIN_HHMM + 5)  # after 9:00

    started = {'n': 0}
    monkeypatch.setattr(LiveTrader, 'start',
                        lambda self: started.__setitem__('n', started['n'] + 1))

    tr = LiveTrader()
    tr.set_auto_mode(True)

    tr.auto_tick()                       # first tick: should fire
    assert pool.fyers_logins == 1
    assert pool.kotak_logins == 1
    assert started['n'] == 1

    tr.auto_tick()                       # same day: must NOT repeat
    assert pool.fyers_logins == 1
    assert started['n'] == 1


def test_auto_skips_non_trading_day(monkeypatch):
    pool = _AutoPool()
    _patch(monkeypatch, pool, hhmm=1000, trading_day=False)
    tr = LiveTrader()
    tr.set_auto_mode(True)
    tr.auto_tick()
    assert pool.fyers_logins == 0

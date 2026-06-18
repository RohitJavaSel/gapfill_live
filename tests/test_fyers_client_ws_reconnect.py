"""
WS hard-reconnect on Fyers error -99.

Fyers' WebSocket accumulates server-side state after ~24h and starts returning
code -99 ("Please provide less than 5000 symbols") on a STILL-OPEN socket. The
fix counts consecutive -99s and, past a threshold, does a full TCP close+reopen
(the only thing that clears Fyers' server state), rate-limited by a cooldown.

These tests drive _ws_on_error / _ws_on_connect / _hard_reconnect directly with
the broker SDK stubbed (see conftest.py), mocking time so no real sleeping or
clock dependence.
"""
from unittest.mock import MagicMock

import pytest

from backend.fyers_client import (
    FyersClient,
    WS_HARD_RECONNECT_ERROR_THRESHOLD,
    WS_HARD_RECONNECT_COOLDOWN_SEC,
)

ERR99 = {'code': -99, 'message': 'Please provide less than 5000 symbols'}


@pytest.fixture
def client():
    return FyersClient(account_id='TEST')


# ── error-streak / threshold logic (───────────────────────────────────────────
def test_three_consecutive_99_trigger_one_hard_reconnect(client):
    client._hard_reconnect = MagicMock()
    for _ in range(WS_HARD_RECONNECT_ERROR_THRESHOLD):
        client._ws_on_error(dict(ERR99))
    assert client._hard_reconnect.call_count == 1


def test_two_99_below_threshold_does_not_reconnect(client):
    client._hard_reconnect = MagicMock()
    client._ws_on_error(dict(ERR99))
    client._ws_on_error(dict(ERR99))
    assert client._consecutive_ws_errors == 2
    assert client._hard_reconnect.call_count == 0


def test_non_99_errors_do_not_increment(client):
    client._hard_reconnect = MagicMock()
    client._ws_on_error({'code': -1, 'message': 'transient'})
    client._ws_on_error({'code': 0, 'message': 'whatever'})
    client._ws_on_error('a bare string, not a dict')
    assert client._consecutive_ws_errors == 0
    assert client._hard_reconnect.call_count == 0


def test_a_99_then_non_99_resets_streak(client):
    client._hard_reconnect = MagicMock()
    client._ws_on_error(dict(ERR99))           # streak 1
    client._ws_on_error({'code': -1})          # non-99 resets
    assert client._consecutive_ws_errors == 0
    client._ws_on_error(dict(ERR99))           # streak 1 again
    client._ws_on_error(dict(ERR99))           # streak 2
    assert client._hard_reconnect.call_count == 0


def test_on_connect_resets_streak(client):
    client._hard_reconnect = MagicMock()
    client._ws = MagicMock()                   # _ws_on_connect may call subscribe
    client._ws_on_error(dict(ERR99))
    client._ws_on_error(dict(ERR99))           # streak 2 (below threshold)
    client._ws_on_connect()
    assert client._consecutive_ws_errors == 0
    client._ws_on_error(dict(ERR99))
    client._ws_on_error(dict(ERR99))           # only 2 since reset → no reconnect
    assert client._hard_reconnect.call_count == 0


# ── real _hard_reconnect: close+reopen, cooldown (─────────────────────────────
@pytest.fixture
def reconnect_env(client, monkeypatch):
    """Real _hard_reconnect with mocked clock, sleep and start_ws."""
    clock = {'t': 100_000.0}
    monkeypatch.setattr('backend.fyers_client.time.time', lambda: clock['t'])
    monkeypatch.setattr('backend.fyers_client.time.sleep', lambda *_: None)
    client.start_ws = MagicMock()
    client._desired_symbols = {'NSE:SBIN-EQ', 'NSE:RELIANCE-EQ'}
    client._on_tick = lambda *_: None
    return client, clock


def test_hard_reconnect_closes_old_socket_and_reopens(reconnect_env):
    client, _ = reconnect_env
    old_ws = MagicMock()
    client._ws = old_ws
    for _ in range(WS_HARD_RECONNECT_ERROR_THRESHOLD):
        client._ws_on_error(dict(ERR99))
    old_ws.close_connection.assert_called_once()          # full TCP close
    client.start_ws.assert_called_once()                  # reopened
    syms_arg = list(client.start_ws.call_args.args[0])
    assert set(syms_arg) == {'NSE:SBIN-EQ', 'NSE:RELIANCE-EQ'}
    assert client._consecutive_ws_errors == 0             # streak reset on success


def test_cooldown_blocks_second_reconnect_within_window(reconnect_env):
    client, clock = reconnect_env
    for _ in range(3):
        client._ws_on_error(dict(ERR99))
    assert client.start_ws.call_count == 1
    # second burst still inside the cooldown window → reopen suppressed
    for _ in range(3):
        client._ws_on_error(dict(ERR99))
    assert client.start_ws.call_count == 1


def test_reconnect_allowed_after_cooldown_expires(reconnect_env):
    client, clock = reconnect_env
    for _ in range(3):
        client._ws_on_error(dict(ERR99))
    assert client.start_ws.call_count == 1
    clock['t'] += WS_HARD_RECONNECT_COOLDOWN_SEC + 1      # advance past cooldown
    for _ in range(3):
        client._ws_on_error(dict(ERR99))
    assert client.start_ws.call_count == 2


def test_hard_reconnect_clears_start_ws_cooldown(reconnect_env):
    """start_ws's own 15s anti-flap cooldown must not block a deliberate reconnect."""
    client, _ = reconnect_env
    client._ws_start_cooldown_until = 9_999_999_999.0     # far future
    client._ws = MagicMock()
    client._hard_reconnect()
    assert client._ws_start_cooldown_until == 0.0
    client.start_ws.assert_called_once()


def test_hard_reconnect_with_empty_symbols_still_starts(reconnect_env):
    client, _ = reconnect_env
    client._desired_symbols = set()
    client._ws = MagicMock()
    client._hard_reconnect()
    client.start_ws.assert_called_once()
    assert list(client.start_ws.call_args.args[0]) == []

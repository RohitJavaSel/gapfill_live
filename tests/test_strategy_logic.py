"""Trailing-SL, Wilder ATR, F-filter, and symbol conversion."""
from backend import config
from backend.strategy import _wilder_atr, f_filter_decision, update_trail
from backend.universe import to_fyers_symbol
from backend.kotak_client import _fyers_to_kotak_symbol


def test_update_trail_long_moves_up_and_exits():
    pos = {'direction': 'LONG', 'atr': 2.0, 'watermark': 100.0, 'trail_sl': 96.0}
    # Price rises → watermark up, trail ratchets up (never down)
    assert update_trail(pos, 110.0) == 'HOLD'
    assert pos['watermark'] == 110.0
    assert pos['trail_sl'] == 110.0 - config.TRAIL_ATR_MULT * 2.0
    prev_trail = pos['trail_sl']
    # A lower price must NOT lower the trail
    update_trail(pos, 108.0)
    assert pos['trail_sl'] == prev_trail
    # Cross the trail → EXIT
    assert update_trail(pos, pos['trail_sl'] - 0.01) == 'EXIT'


def test_update_trail_short_moves_down_and_exits():
    pos = {'direction': 'SHORT', 'atr': 2.0, 'watermark': 100.0, 'trail_sl': 104.0}
    assert update_trail(pos, 90.0) == 'HOLD'
    assert pos['watermark'] == 90.0
    assert pos['trail_sl'] == 90.0 + config.TRAIL_ATR_MULT * 2.0
    assert update_trail(pos, pos['trail_sl'] + 0.01) == 'EXIT'


def test_wilder_atr_basic():
    # Constant 1-wide bars → ATR should converge to ~1.0
    highs  = [101 + i for i in range(20)]
    lows   = [100 + i for i in range(20)]
    closes = [100.5 + i for i in range(20)]
    atr = _wilder_atr(highs, lows, closes, period=14)
    assert atr is not None
    assert 0.5 < atr < 2.0


def test_f_filter_fade_when_nifty_flat():
    # NIFTY gap within threshold → FADE; gap-up stock faded => SHORT
    mode, d = f_filter_decision(stock_gap=+0.8, nifty_gap=0.1)
    assert mode == 'FADE' and d == -1
    mode, d = f_filter_decision(stock_gap=-0.8, nifty_gap=0.1)
    assert mode == 'FADE' and d == +1


def test_f_filter_ride_and_skip_on_strong_nifty():
    thr = config.F_NIFTY_THR
    # Strong gap-up day → ride gap-ups (LONG), skip gap-downs
    assert f_filter_decision(+0.8, thr + 1)[0] == 'RIDE'
    assert f_filter_decision(+0.8, thr + 1)[1] == +1
    assert f_filter_decision(-0.8, thr + 1)[0] == 'SKIP'


def test_symbol_conversions():
    assert to_fyers_symbol('SBIN.NS') == 'NSE:SBIN-EQ'
    assert _fyers_to_kotak_symbol('NSE:SBIN-EQ') == 'SBIN-EQ'

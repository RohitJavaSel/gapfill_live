"""Cost-stack and gross-P&L math."""
from backend import config
from backend.trader import _calc_costs, _gross_pnl


def test_gross_pnl_long_and_short():
    # LONG: profit when exit > entry
    assert _gross_pnl('LONG', 100.0, 105.0, 10) == 50.0
    assert _gross_pnl('LONG', 100.0, 95.0, 10) == -50.0
    # SHORT: profit when exit < entry
    assert _gross_pnl('SHORT', 100.0, 95.0, 10) == 50.0
    assert _gross_pnl('SHORT', 100.0, 105.0, 10) == -50.0


def test_calc_costs_sell_includes_stt_buy_does_not():
    price, qty = 100.0, 100      # turnover = 10,000
    buy_cost  = _calc_costs('BUY', price, qty)
    sell_cost = _calc_costs('SELL', price, qty)
    # STT (intraday) is charged on the SELL leg only, so SELL costs more.
    assert sell_cost > buy_cost
    # Brokerage is capped, and on 10k turnover the % (0.0003*10000=3) is below cap.
    assert buy_cost > 0


def test_brokerage_cap_applied_on_large_turnover():
    # turnover 10,00,000 → 0.0003*1e6 = 300 > cap(20). Brokerage must be capped.
    big = _calc_costs('BUY', 1000.0, 1000)
    # Recompute expected brokerage component is capped at 20 (not 300).
    assert big < 300  # would be way higher if cap weren't applied

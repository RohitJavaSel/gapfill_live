"""Unit tests for backend.instrument_master — per-symbol NSE tick/lot rounding.

No network: a synthetic Kotak-format scrip master is injected via _parse(), so the
tests verify column parsing (incl. the dTickSize/lPrecision encoding and a trailing
space in the header), per-symbol lookup, directional rounding, and graceful fallback.
"""
from backend.instrument_master import InstrumentMaster, _FALLBACK_TICK, _today_str

# Compact but column-name-faithful sample. _parse keys off header NAMES, not order.
# Note the trailing space after 'dTickSize' — the real Kotak header has it; _parse strips it.
# tick_rupees = dTickSize / 10**lPrecision  → ONGC-EQ: 5/10**2 = 0.05
SAMPLE_CSV = (
    "pSymbolName,pTrdSymbol,pGroup,dTickSize ,lLotSize,lPrecision\n"
    "ONGC,ONGC-EQ,EQ,5,1,2\n"            # 0.05 tick (the bug symbol)
    "ONGC,ONGC-BL,BL,5,1,2\n"            # block series — must NOT shadow the EQ by-name
    "MIDCAP,MIDCAP-EQ,EQ,10,1,2\n"       # 0.10 tick
    "PENNY,PENNY-EQ,EQ,1,50,2\n"         # 0.01 tick, lot 50
)


def _im():
    m = InstrumentMaster(cache_dir="./_test_cache_unused")
    m._parse(SAMPLE_CSV)
    m._loaded_date = _today_str()   # loaded-for-today, so _ensure_loaded() skips the network
    return m


def test_tick_parsing_dtick_over_precision():
    m = _im()
    assert m.get_tick_size("NSE:ONGC-EQ") == 0.05      # 5 / 10**2
    assert m.get_tick_size("ONGC-EQ") == 0.05          # NSE: prefix optional
    assert m.get_tick_size("MIDCAP-EQ") == 0.10
    assert m.get_tick_size("PENNY-EQ") == 0.01
    print("ok tick parsing")


def test_ongc_247_23_rounds_to_247_25():
    # The reported rejection: 247.23 is a 0.01 multiple but NOT a 0.05 multiple.
    m = _im()
    assert m.round_to_tick("NSE:ONGC-EQ", 247.23, "nearest") == 247.25
    print("ok ONGC 247.23 -> 247.25")


def test_band_boundary_cases():
    m = _im()
    # 0.10-tick symbol (old heuristic would have used 0.10 only in the 1000-5000 band;
    # now it's per-symbol regardless of price):
    assert m.round_to_tick("MIDCAP-EQ", 1247.07, "nearest") == 1247.10
    assert m.round_to_tick("MIDCAP-EQ", 1247.04, "nearest") == 1247.00
    # 0.01-tick symbol:
    assert m.round_to_tick("PENNY-EQ", 0.0149, "nearest") == 0.01
    assert m.round_to_tick("PENNY-EQ", 0.0151, "nearest") == 0.02
    print("ok band-boundary cases")


def test_directional_rounding():
    m = _im()  # ONGC tick 0.05
    # up (short stop) / down (long stop)
    assert m.round_to_tick("ONGC-EQ", 247.23, "up") == 247.25
    assert m.round_to_tick("ONGC-EQ", 247.23, "down") == 247.20
    # a value already on a tick must be a no-op for both directions (epsilon guard)
    assert m.round_to_tick("ONGC-EQ", 247.25, "up") == 247.25
    assert m.round_to_tick("ONGC-EQ", 247.25, "down") == 247.25
    print("ok directional rounding")


def test_lot_size():
    m = _im()
    assert m.get_lot_size("PENNY-EQ") == 50
    assert m.get_lot_size("ONGC-EQ") == 1
    print("ok lot size")


def test_bare_name_resolves_to_eq_not_block():
    # 'ONGC' (no -EQ) must resolve to the EQ series, never the BL block row.
    m = _im()
    assert m.get_tick_size("ONGC") == 0.05
    assert "ONGC" in m._by_name and m._by_name["ONGC"]["tick"] == 0.05
    print("ok bare-name -> EQ")


def test_unknown_symbol_falls_back():
    m = _im()
    assert m.get_tick_size("NOTLISTED-EQ") == _FALLBACK_TICK       # 0.05 last-resort
    # fallback tick still yields a sane rounding (247.23 -> 247.25 at 0.05)
    assert m.round_to_tick("NOTLISTED-EQ", 247.23, "nearest") == 247.25
    print("ok unknown-symbol fallback")


def test_trailing_space_header_is_handled():
    # The real Kotak header has 'dTickSize ' with a trailing space; _parse must strip it.
    m = _im()
    assert "ONGC-EQ" in m._by_trd        # parsed at all => header names matched
    print("ok trailing-space header")


if __name__ == "__main__":
    test_tick_parsing_dtick_over_precision()
    test_ongc_247_23_rounds_to_247_25()
    test_band_boundary_cases()
    test_directional_rounding()
    test_lot_size()
    test_bare_name_resolves_to_eq_not_block()
    test_unknown_symbol_falls_back()
    test_trailing_space_header_is_handled()
    print("\nALL PASS")

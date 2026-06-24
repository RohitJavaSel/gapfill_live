"""
Gap-Fill scanner + E4_ATR_TRAIL logic — live-trader edition.

Mirrors the paper-trader strategy.py exactly.
ATR is read from the shared warehouse (paper trader keeps it fresh).
Falls back to a live Fyers /history call if warehouse data is absent.
"""
from __future__ import annotations
import csv
import logging
from datetime import datetime, timedelta
from typing import List, Dict, Optional

import pytz

from . import config
from .universe import get_active_universe, to_fyers_symbol
from .fyers_client import get_client

log = logging.getLogger(__name__)
IST = pytz.timezone('Asia/Kolkata')


# ── Wilder ATR ────────────────────────────────────────────────────────────────
def _wilder_atr(highs: list, lows: list, closes: list, period: int = 14) -> Optional[float]:
    n = len(closes)
    if n < period + 1:
        return None
    trs = []
    for i in range(1, n):
        h, l, pc = highs[i], lows[i], closes[i - 1]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    if len(trs) < period:
        return None
    atr = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr = (atr * (period - 1) + tr) / period
    return atr


# ── Warehouse ATR reader ───────────────────────────────────────────────────────
def _prevday_atr_from_warehouse(ns_sym: str, period: int = 14) -> Optional[float]:
    """Read Wilder ATR(period) from prior trading day's 5m bars in the warehouse.

    The warehouse stores CSV files at:
        {WAREHOUSE_DIR}/{SYMBOL_WITHOUT_NS}/5m.csv

    Each row: epoch_timestamp, open, high, low, close, volume
    (No header row in some versions — we handle both by skipping non-numeric first rows.)
    """
    sym      = ns_sym.replace('.NS', '')
    csv_path = config.WAREHOUSE_DIR / sym / '5m.csv'
    if not csv_path.exists():
        return None
    try:
        today_ist = datetime.now(IST).date()
        rows = []
        with csv_path.open(encoding='utf-8') as fh:
            reader = csv.reader(fh)
            for row in reader:
                if not row:
                    continue
                try:
                    ts    = int(float(row[0]))
                    dt    = datetime.fromtimestamp(ts, tz=IST).date()
                    if dt < today_ist:           # only prior-day bars
                        rows.append((float(row[2]), float(row[3]), float(row[4])))
                except (ValueError, IndexError):
                    continue  # skip header or malformed rows
        if len(rows) < period + 1:
            return None
        highs  = [r[0] for r in rows]
        lows   = [r[1] for r in rows]
        closes = [r[2] for r in rows]
        return _wilder_atr(highs, lows, closes, period)
    except Exception as e:
        log.warning("warehouse ATR read failed for %s: %s", ns_sym, e)
        return None


def _prev_close_from_warehouse(ns_sym: str):
    """Return (close, date) of the most recent pre-today 5m bar in the warehouse,
    or (None, None). The date lets the caller verify the bar is the *prior trading
    day* (a stale warehouse — e.g. missing yesterday — must not be trusted; this was
    the 2026-06-23 TECHM bug)."""
    sym      = ns_sym.replace('.NS', '')
    csv_path = config.WAREHOUSE_DIR / sym / '5m.csv'
    if not csv_path.exists():
        return None, None
    try:
        today_ist = datetime.now(IST).date()
        last_close, last_date = None, None
        with csv_path.open(encoding='utf-8') as fh:
            for row in csv.reader(fh):
                if not row:
                    continue
                try:
                    ts = int(float(row[0]))
                    d  = datetime.fromtimestamp(ts, tz=IST).date()
                    if d < today_ist:
                        last_close, last_date = float(row[4]), d
                except (ValueError, IndexError):
                    continue
        return last_close, last_date
    except Exception:
        return None, None


def _prior_trading_day(d):
    """Most recent NSE trading day strictly before d (skips weekends + NSE_HOLIDAYS)."""
    c = d - timedelta(days=1)
    for _ in range(15):
        if c.weekday() < 5 and c.isoformat() not in config.NSE_HOLIDAYS:
            return c
        c -= timedelta(days=1)
    return c


def compute_atr(fyers_sym: str, period: int = 14) -> Optional[float]:
    """Wilder ATR — warehouse first, live REST fallback."""
    ns_sym = fyers_sym[4:-3] + '.NS' if fyers_sym.startswith('NSE:') and fyers_sym.endswith('-EQ') else fyers_sym
    atr = _prevday_atr_from_warehouse(ns_sym, period)
    if atr is not None:
        return atr
    log.info("ATR warehouse miss for %s — fetching from Fyers /history", ns_sym)
    fy  = get_client()
    now = datetime.now(IST)
    candles = fy.get_history(fyers_sym, '5', now - timedelta(days=5), now)
    if not candles or len(candles) < period + 1:
        return None
    return _wilder_atr([c[2] for c in candles], [c[3] for c in candles], [c[4] for c in candles], period)


# ── Quote chunker ─────────────────────────────────────────────────────────────
def _chunked_quotes(symbols: List[str], chunk: int = 50) -> Dict[str, dict]:
    fy  = get_client()
    out = {}
    for i in range(0, len(symbols), chunk):
        out.update(fy.get_quotes(symbols[i:i + chunk]))
    return out


# ── F-filter (NIFTY 9:15 gap regime switch) ───────────────────────────────────
def nifty_915_gap(fy) -> Optional[float]:
    try:
        q = fy.get_quotes([config.NIFTY_FYERS_SYM])
        v = q.get(config.NIFTY_FYERS_SYM, {})
        opn = v.get('o') or v.get('open_price')
        pc  = v.get('prev_close_price') or v.get('pc')
        if opn and pc and pc > 0:
            return (opn - pc) / pc * 100.0
    except Exception as e:
        log.warning("nifty_915_gap failed: %s", e)
    return None


def f_filter_decision(stock_gap: float, nifty_gap: Optional[float]):
    """Returns ('FADE'|'RIDE'|'SKIP', direction_int).
    direction_int: +1 = LONG, -1 = SHORT (relevant for RIDE mode only).
    """
    if not config.F_FILTER_ON or nifty_gap is None:
        direction = +1 if stock_gap < 0 else -1
        return 'FADE', direction

    thr = config.F_NIFTY_THR
    if nifty_gap > thr:
        # Strong gap-up day → ride gap-ups (LONG), skip gap-downs
        if stock_gap > 0:
            return 'RIDE', +1
        else:
            return 'SKIP', 0
    elif nifty_gap < -thr:
        # Strong gap-down day → ride gap-downs (SHORT), skip gap-ups
        if stock_gap < 0:
            return 'RIDE', -1
        else:
            return 'SKIP', 0
    else:
        direction = +1 if stock_gap < 0 else -1
        return 'FADE', direction


# ── Main scanner ──────────────────────────────────────────────────────────────
def scan_picks() -> List[dict]:
    """Return hydrated picks ready for order placement.

    Each pick dict contains:
      ns_symbol, fyers_symbol, direction, gap_pct, prev_close, open (entry),
      atr, init_sl, trail_sl, watermark, qty, opened_at
    """
    active_ns  = get_active_universe()
    fyers_syms = [to_fyers_symbol(s) for s in active_ns]
    quotes     = _chunked_quotes(fyers_syms)

    fy            = get_client()
    today_915_gap = nifty_915_gap(fy) if config.F_FILTER_ON else None
    log.info("F-filter on=%s, NIFTY 9:15 gap=%s, threshold=%.2f%%",
             config.F_FILTER_ON,
             f"{today_915_gap:+.3f}%" if today_915_gap is not None else "None",
             config.F_NIFTY_THR)

    candidates = []
    skipped = {'no_quote': 0, 'bad_data': 0, 'too_expensive': 0, 'out_of_band': 0, 'low_volume': 0, 'stale_data': 0}

    for ns_sym, fy_sym in zip(active_ns, fyers_syms):
        q = quotes.get(fy_sym)
        if not q:
            skipped['no_quote'] += 1
            continue

        # ── prev_close (Tier 1): Fyers quote (primary, freshness-checked via tt) →
        #    warehouse last-5m close IF it is the prior trading day → else SKIP (no bad data) ──
        q_pc = q.get('prev_close_price') or q.get('pc')
        tt   = q.get('tt')
        q_fresh = bool(tt) and (datetime.now(IST).timestamp() - float(tt)) <= config.QUOTE_FRESH_SECS
        wh_pc, wh_date = _prev_close_from_warehouse(ns_sym)
        wh_fresh = (wh_pc is not None and wh_pc > 0
                    and wh_date == _prior_trading_day(datetime.now(IST).date()))
        if q_pc and q_pc > 0 and q_fresh:
            prev_close, pc_src = q_pc, 'quote'
        elif wh_fresh:
            prev_close, pc_src = wh_pc, 'warehouse'
        else:
            skipped['stale_data'] += 1
            log.info("Skip %s: no fresh prev_close (quote=%s, wh=%s@%s, prior_td=%s)",
                     ns_sym, 'fresh' if q_fresh else 'stale', wh_pc, wh_date,
                     _prior_trading_day(datetime.now(IST).date()))
            continue

        opn    = q.get('o') or q.get('open_price')
        volume = q.get('volume') or 0
        if not opn or opn <= 0:
            skipped['bad_data'] += 1
            continue
        if volume < config.MIN_PRE_MARKET_VOLUME:
            skipped['low_volume'] += 1
            continue
        if abs((opn - prev_close) / prev_close) > 0.20:   # sanity: open within 20% of prev_close
            log.warning("Suspect data %s: prev_close=%.2f open=%.2f (src=%s) — skipped",
                        ns_sym, prev_close, opn, pc_src)
            skipped['bad_data'] += 1
            continue
        if opn > config.MAX_PRICE:
            skipped['too_expensive'] += 1
            continue

        gap_pct = (opn - prev_close) / prev_close * 100.0
        agap    = abs(gap_pct)
        if not (config.MIN_GAP_PCT <= agap <= config.MAX_GAP_PCT):
            skipped['out_of_band'] += 1
            continue

        direction = 'SHORT' if gap_pct > 0 else 'LONG'
        candidates.append({
            'ns_symbol':   ns_sym,
            'fyers_symbol':fy_sym,
            'direction':   direction,
            'gap_pct':     round(gap_pct, 3),
            'abs_gap':     agap,
            'prev_close':  prev_close,
            'open':        opn,
            'entry':       opn,
        })

    log.info("scan: universe=%d candidates=%d skipped=%s",
             len(active_ns), len(candidates), skipped)

    # Sort by largest gap, take SCAN_QUEUE_SIZE
    candidates.sort(key=lambda x: x['abs_gap'], reverse=True)
    top = candidates[:config.SCAN_QUEUE_SIZE]

    # Apply F-filter
    final = []
    for p in top:
        stock_gap = (p['open'] - p['prev_close']) / p['prev_close'] * 100.0
        mode, dir_int = f_filter_decision(stock_gap, today_915_gap)
        if mode == 'SKIP':
            log.info("F-filter SKIP %s gap=%+.3f%%", p['ns_symbol'], stock_gap)
            continue
        if mode == 'RIDE':
            p['direction']     = 'LONG' if dir_int == +1 else 'SHORT'
            p['f_filter_mode'] = 'RIDE'
        else:
            p['f_filter_mode'] = 'FADE'
        final.append(p)

    # Hydrate: ATR, init_sl, qty
    picks = []
    for p in final:
        atr = compute_atr(p['fyers_symbol'], config.ATR_PERIOD)
        if not atr or atr <= 0:
            log.warning("Skip %s: ATR not available", p['ns_symbol'])
            continue
        entry = p['entry']
        qty = int(config.PER_TRADE_RS // entry)
        if qty < config.MIN_QTY:
            log.info("Skip %s: qty=%d < MIN_QTY=%d (entry=%.2f)",
                     p['ns_symbol'], qty, config.MIN_QTY, entry)
            continue

        # SL distance = tighter of 4xATR or 1% of entry (Arijit's backtested formula).
        # REVERTED 2026-06-24 from the Tier-2 Rs300 cap: at qty for a ~Rs1L position the
        # Rs300 cap = ~0.3%, which sat *inside* the 0.5% entry buffer + opening-range noise
        # and instant-stopped all 5 trades on 2026-06-24 (-Rs3,495). Arijit's 1-month forward
        # test validates min(4xATR, 1%) as the designed live behavior.
        #   --- Tier-2 Rs300 cap (kept for traceability; superseded by the SL sweep backtest) ---
        #   rupee_dist  = config.RUPEE_SL_CAP / qty
        #   sl_distance = min(config.INIT_ATR_MULT * atr, rupee_dist)
        atr_dist    = config.INIT_ATR_MULT * atr
        pct_dist    = entry * 0.01
        sl_distance = min(atr_dist, pct_dist)
        effective_atr = sl_distance / config.INIT_ATR_MULT if config.INIT_ATR_MULT else atr
        if pct_dist < atr_dist:
            log.info("1%% SL cap binds for %s: dist=%.4f (vs 4xATR=%.4f, entry=%.2f)",
                     p['ns_symbol'], sl_distance, atr_dist, entry)

        init_sl = (entry - sl_distance
                   if p['direction'] == 'LONG'
                   else entry + sl_distance)
        scale_out_target = (entry + config.SCALE_OUT_ATR_MULT * effective_atr
                            if p['direction'] == 'LONG'
                            else entry - config.SCALE_OUT_ATR_MULT * effective_atr)
        p.update({
            'raw_atr':   round(atr, 4),
            'atr':       round(effective_atr, 4),
            'init_sl':   round(init_sl, 2),
            'trail_sl':  round(init_sl, 2),
            'scale_out_target': round(scale_out_target, 2),
            'watermark': entry,
            'qty':       qty,
        })
        picks.append(p)
        log.info("PICK %s %s qty=%d entry=%.2f gap=%+.3f%% ATR=%.4f (raw=%.4f) init_sl=%.2f",
                 p['ns_symbol'], p['direction'], qty, entry, p['gap_pct'], effective_atr, atr, init_sl)

    return picks


# ── Trail update (same formula as paper trader) ───────────────────────────────
def update_trail(pos: dict, last_price: float) -> str:
    """Update trailing SL in-place. Returns 'EXIT' if SL crossed, else 'HOLD'."""
    atr = pos['atr']
    if pos['direction'] == 'LONG':
        if last_price > pos['watermark']:
            pos['watermark'] = last_price
            new_trail = last_price - config.TRAIL_ATR_MULT * atr
            if new_trail > pos['trail_sl']:
                pos['trail_sl'] = round(new_trail, 2)
        if last_price <= pos['trail_sl']:
            return 'EXIT'
    else:  # SHORT
        if last_price < pos['watermark']:
            pos['watermark'] = last_price
            new_trail = last_price + config.TRAIL_ATR_MULT * atr
            if new_trail < pos['trail_sl']:
                pos['trail_sl'] = round(new_trail, 2)
        if last_price >= pos['trail_sl']:
            return 'EXIT'
    return 'HOLD'

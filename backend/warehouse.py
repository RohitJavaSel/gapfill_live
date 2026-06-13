"""
warehouse.py — local OHLCV 5-minute bar store for the live trader.

Layout:   data/warehouse/{SYMBOL}/5m.csv
Row:      epoch_ts,open,high,low,close,volume    (no header)

This is the programmatic counterpart to the standalone `fetch_history.py`
script. It writes exactly the same files that `strategy.py` reads (for ATR and
prev-close), and powers the /api/warehouse/{status,bootstrap,refresh} routes
in app.py.

Public API (used by app.py):
    status()              -> coverage report dict
    bootstrap(fy, days)   -> bulk (re)download last `days` of 5m bars for all
    run_daily(fy)         -> incremental refresh (append bars since last stored)
"""
from __future__ import annotations

import csv
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Optional, Tuple

import pytz

from . import config
from .universe import get_active_universe, to_fyers_symbol

log = logging.getLogger(__name__)
IST = pytz.timezone('Asia/Kolkata')

# Bootstrap can request more days than a single Fyers /history call allows for
# intraday resolutions, so we fetch in windows of this many days and stitch.
_FETCH_WINDOW_DAYS = 30
# A symbol counts as "fresh" if its newest bar is within this many days. This
# tolerates weekends / holidays without flagging every symbol as stale.
_FRESH_WITHIN_DAYS = 4


# ── Path helpers ────────────────────────────────────────────────────────────
def _clean_stock(ns_sym: str) -> str:
    """'SBIN.NS' -> 'SBIN' (matches strategy.py's warehouse key)."""
    return ns_sym.replace('.NS', '')


def _clean_index(fyers_sym: str) -> str:
    """'NSE:NIFTY50-INDEX' -> 'NIFTY50-INDEX'."""
    return fyers_sym.split(':', 1)[-1]


def _csv_path(symbol_clean: str) -> Path:
    return config.WAREHOUSE_DIR / symbol_clean / '5m.csv'


# ── Low-level CSV helpers ───────────────────────────────────────────────────
def _read_rows(path: Path) -> List[list]:
    if not path.exists():
        return []
    rows = []
    try:
        with path.open(encoding='utf-8') as fh:
            for row in csv.reader(fh):
                if not row:
                    continue
                try:
                    int(float(row[0]))   # validate timestamp (skip headers)
                except (ValueError, IndexError):
                    continue
                rows.append(row)
    except Exception as e:
        log.warning("read %s failed: %s", path, e)
    return rows


def _bar_count(path: Path) -> int:
    return len(_read_rows(path))


def _last_ts(path: Path) -> Optional[int]:
    rows = _read_rows(path)
    if not rows:
        return None
    try:
        return max(int(float(r[0])) for r in rows)
    except (ValueError, IndexError):
        return None


def _write_bars(symbol_clean: str, candles: List[list], *, append: bool,
                keep_days: Optional[int] = None):
    """Write candles to the symbol's 5m.csv.

    When append=True, existing bars are kept and only candles with a NEW
    timestamp are added (deduplicated and re-sorted by timestamp).

    When keep_days is set, bars older than `keep_days` are pruned — a rolling
    window so the oldest day is dropped as new days are added (storage stays
    flat and the file is rewritten in place).
    """
    out_dir = config.WAREHOUSE_DIR / symbol_clean
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / '5m.csv'

    if append:
        existing = _read_rows(path)
        seen = {int(float(r[0])) for r in existing}
        merged = existing + [c for c in candles
                             if int(float(c[0])) not in seen]
        candles = merged

    if keep_days:
        cutoff = (datetime.now(IST) - timedelta(days=keep_days)).timestamp()
        candles = [c for c in candles if float(c[0]) >= cutoff]

    candles = sorted(candles, key=lambda r: int(float(r[0])))

    with path.open('w', newline='', encoding='utf-8') as fh:
        w = csv.writer(fh)
        for c in candles:
            w.writerow(c)
    return _bar_count(path)


# ── Fetch (windowed to respect Fyers intraday range limits) ─────────────────
def _fetch_range(fy, fyers_sym: str, from_dt: datetime,
                 to_dt: datetime) -> List[list]:
    out: List[list] = []
    cursor = from_dt
    while cursor < to_dt:
        window_end = min(cursor + timedelta(days=_FETCH_WINDOW_DAYS), to_dt)
        try:
            candles = fy.get_history(fyers_sym, '5', cursor, window_end)
            if candles:
                out.extend(candles)
        except Exception as e:
            log.warning("history %s [%s→%s] failed: %s",
                        fyers_sym, cursor.date(), window_end.date(), e)
        cursor = window_end
    return out


# ── Bootstrap (bulk) ────────────────────────────────────────────────────────
def bootstrap(fy, days: int = 60) -> dict:
    """Full (re)download of the last `days` of 5m bars for every stock + NIFTY."""
    if not fy or not fy.is_authenticated():
        raise RuntimeError("Fyers client not authenticated")

    universe = get_active_universe()
    now      = datetime.now(IST)
    from_dt  = now - timedelta(days=days)
    log.info("warehouse.bootstrap: %d symbols, last %d days", len(universe), days)

    ok = failed = total_bars = 0
    for i, ns_sym in enumerate(universe, 1):
        candles = _fetch_range(fy, to_fyers_symbol(ns_sym), from_dt, now)
        if candles:
            n = _write_bars(_clean_stock(ns_sym), candles, append=False)
            total_bars += n
            ok += 1
        else:
            failed += 1
        if i % 50 == 0:
            log.info("  bootstrap progress: %d / %d", i, len(universe))

    # NIFTY index (used by the F-filter / display)
    idx_bars = 0
    idx_candles = _fetch_range(fy, config.NIFTY_FYERS_SYM, from_dt, now)
    if idx_candles:
        idx_bars = _write_bars(_clean_index(config.NIFTY_FYERS_SYM),
                               idx_candles, append=False)

    res = {'symbols_ok': ok, 'symbols_failed': failed,
           'total_bars': total_bars, 'index_bars': idx_bars, 'days': days}
    log.info("warehouse.bootstrap done: %s", res)
    return res


# ── Incremental refresh ─────────────────────────────────────────────────────
def run_daily(fy, keep_days: Optional[int] = None) -> dict:
    """Append bars since the last stored timestamp for each symbol, then prune
    to a rolling `keep_days` window (defaults to config.WAREHOUSE_KEEP_DAYS).

    Falls back to a 10-day window when a symbol has no stored bars yet
    (enough for ATR(14) on 5m bars).
    """
    if not fy or not fy.is_authenticated():
        raise RuntimeError("Fyers client not authenticated")

    if keep_days is None:
        keep_days = config.WAREHOUSE_KEEP_DAYS

    universe = get_active_universe()
    now      = datetime.now(IST)
    log.info("warehouse.run_daily: refreshing %d symbols (keep %d days)",
             len(universe), keep_days)

    ok = failed = added = 0

    def _refresh(symbol_clean: str, fyers_sym: str) -> Tuple[bool, int]:
        path = _csv_path(symbol_clean)
        last = _last_ts(path)
        before = _bar_count(path)
        if last is None:
            from_dt = now - timedelta(days=min(10, keep_days))
        else:
            # start one second after the last stored bar
            from_dt = datetime.fromtimestamp(last + 1, tz=IST)
        candles = _fetch_range(fy, fyers_sym, from_dt, now) if from_dt < now else []
        # Always rewrite with the rolling-window prune applied, even when there
        # are no new bars, so the oldest day is dropped over time.
        after = _write_bars(symbol_clean, candles, append=True, keep_days=keep_days)
        if not candles and last is not None:
            return True, 0
        if not candles:
            return False, 0
        return True, max(after - before, 0)

    for ns_sym in universe:
        success, n = _refresh(_clean_stock(ns_sym), to_fyers_symbol(ns_sym))
        if success:
            ok += 1
            added += n
        else:
            failed += 1

    # Index
    _refresh(_clean_index(config.NIFTY_FYERS_SYM), config.NIFTY_FYERS_SYM)

    res = {'symbols_ok': ok, 'symbols_failed': failed, 'bars_added': added}
    log.info("warehouse.run_daily done: %s", res)
    return res


# ── Coverage report ─────────────────────────────────────────────────────────
def status() -> dict:
    """Coverage report consumed by /api/warehouse/status."""
    universe = get_active_universe()
    today    = datetime.now(IST).date()

    stocks = []
    fresh_count = 0
    for ns_sym in universe:
        sym_clean = _clean_stock(ns_sym)
        path      = _csv_path(sym_clean)
        bars      = _bar_count(path)
        last      = _last_ts(path)
        last_iso  = None
        is_fresh  = False
        if last is not None:
            last_date = datetime.fromtimestamp(last, tz=IST).date()
            last_iso  = last_date.isoformat()
            is_fresh  = (today - last_date).days <= _FRESH_WITHIN_DAYS
        if is_fresh:
            fresh_count += 1
        stocks.append({
            'symbol':  sym_clean,
            'bars':    bars,
            'last':    last_iso,
            'fresh':   is_fresh,
        })

    index_bars = _bar_count(_csv_path(_clean_index(config.NIFTY_FYERS_SYM)))

    return {
        'n_stocks_fresh': fresh_count,
        'n_stocks_total': len(universe),
        'index_bars':     index_bars,
        'stocks':         stocks,
    }

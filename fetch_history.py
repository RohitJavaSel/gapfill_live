"""
fetch_history.py — nightly 5-minute bar downloader for the live trader's warehouse.

Run this once after market close each day:
    python fetch_history.py

Downloads the last 10 trading days of 5m bars for every symbol in the universe
and stores them at:
    data/warehouse/{SYMBOL}/5m.csv

Row format: epoch_timestamp, open, high, low, close, volume
(no header — matches what strategy.py expects)

This makes ATR reads at 9:15 instant (no Fyers REST calls at scan time).
"""
from __future__ import annotations
import csv
import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytz

# Allow running as a top-level script
sys.path.insert(0, str(Path(__file__).resolve().parent))

from backend import config
from backend.fyers_client import get_client
from backend.universe import get_active_universe, to_fyers_symbol

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)-8s %(message)s',
    datefmt='%H:%M:%S',
)
log = logging.getLogger(__name__)
IST = pytz.timezone('Asia/Kolkata')

LOOKBACK_DAYS = 10   # enough for ATR(14) on 5m bars


def fetch_symbol(fy, ns_sym: str) -> int:
    """Fetch and store 5m bars for one symbol. Returns bar count written."""
    fyers_sym = to_fyers_symbol(ns_sym)
    sym_clean = ns_sym.replace('.NS', '')
    out_dir   = config.WAREHOUSE_DIR / sym_clean
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path  = out_dir / '5m.csv'

    now      = datetime.now(IST)
    from_dt  = now - timedelta(days=LOOKBACK_DAYS)

    try:
        candles = fy.get_history(fyers_sym, '5', from_dt, now)
    except Exception as e:
        log.warning("%-20s  fetch failed: %s", sym_clean, e)
        return 0

    if not candles:
        log.warning("%-20s  no data returned", sym_clean)
        return 0

    # Each candle from get_history: [epoch, open, high, low, close, volume]
    with csv_path.open('w', newline='', encoding='utf-8') as fh:
        w = csv.writer(fh)
        for c in candles:
            w.writerow(c)

    log.info("%-20s  %d bars → %s", sym_clean, len(candles), csv_path)
    return len(candles)


def main():
    fy = get_client()
    if not fy.is_authenticated():
        log.error("Not authenticated. Run the server first, complete OAuth, then re-run this script.")
        sys.exit(1)

    universe   = get_active_universe()
    total_syms = len(universe)
    log.info("Fetching 5m bars for %d symbols (last %d days) …", total_syms, LOOKBACK_DAYS)

    ok, failed = 0, 0
    for i, ns_sym in enumerate(universe, 1):
        count = fetch_symbol(fy, ns_sym)
        if count > 0:
            ok += 1
        else:
            failed += 1
        if i % 50 == 0:
            log.info("  progress: %d / %d", i, total_syms)

    log.info("Done. Success=%d  Failed=%d  Warehouse=%s", ok, failed, config.WAREHOUSE_DIR)


if __name__ == '__main__':
    main()

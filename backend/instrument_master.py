"""backend/instrument_master.py — per-symbol NSE tick/lot from Kotak's Scrip Master.

WHY THIS EXISTS
    NSE sets the tick size **monthly, per symbol, based on the prior month's closing
    price** — it cannot be derived from the *current* price. A symbol whose price has
    drifted across a band boundary breaks any price→tick heuristic: e.g. ONGC trading
    at ~247 carries a 0.05 tick (set on a >250 month-end close), so an order at 247.23
    is a valid 0.01 multiple but NOT a 0.05 multiple, and NSE rejects it with
    "Order price is not a multiple of tick size" (exchange error 16283).

    The only correct source is the broker's daily Scrip Master, which carries the
    authoritative per-symbol tick. This module loads it (public auth-free Kotak URL,
    with an SDK fallback and a 0.05 last-resort), caches it to disk, and is thread-safe
    and lazy.

TICK ENCODING (Kotak transformed nse_cm.csv)
    tick_rupees = dTickSize / 10**lPrecision    (e.g. ONGC-EQ: 5 / 10**2 = 0.05)
    Symbols are matched on pTrdSymbol ("ONGC-EQ"); the EQ series is also indexed by
    pSymbolName ("ONGC") so a bare symbol still resolves to the cash-equity row (not the
    BL/block row).
"""
from __future__ import annotations
import csv
import io
import logging
import math
import os
import threading
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Optional

log = logging.getLogger(__name__)

# Public, auth-free Kotak Neo "transformed" scrip master. {date} is YYYY-MM-DD.
_SCRIP_URL_TMPL = os.getenv(
    "GFLT_SCRIP_MASTER_URL_TMPL",
    "https://lapi.kotaksecurities.com/wso2-scripmaster/v1/prod/{date}/transformed/nse_cm.csv",
)
_FALLBACK_TICK = 0.05   # last-resort NSE equity tick if the master is unavailable
_FALLBACK_LOT  = 1


def _today_str() -> str:
    return datetime.now().strftime("%Y-%m-%d")


class InstrumentMaster:
    """Per-symbol NSE tick/lot, lazily loaded from Kotak's daily Scrip Master.

    Thread-safe: a single RLock guards both the (lazy) load and the lookup maps.
    """

    def __init__(self, kotak_client=None, cache_dir: str = "./cache"):
        self._kotak_client = kotak_client          # optional, for the SDK fallback
        self._cache_dir = Path(cache_dir)
        self._lock = threading.RLock()
        self._by_trd: dict[str, dict] = {}         # 'ONGC-EQ' -> {'tick','lot'}
        self._by_name: dict[str, dict] = {}        # 'ONGC'    -> {'tick','lot'} (EQ only)
        self._loaded_date: Optional[str] = None

    # ── public API ──────────────────────────────────────────────────────────
    def get_tick_size(self, symbol: str, exchange: str = "NSE") -> float:
        rec = self._lookup(symbol)
        if rec and rec.get("tick", 0) > 0:
            return rec["tick"]
        log.error("InstrumentMaster: no tick for %r — using last-resort %.2f "
                  "(NSE may reject if the true tick differs)", symbol, _FALLBACK_TICK)
        return _FALLBACK_TICK

    def get_lot_size(self, symbol: str, exchange: str = "NSE") -> int:
        rec = self._lookup(symbol)
        if rec and rec.get("lot", 0) > 0:
            return rec["lot"]
        log.error("InstrumentMaster: no lot for %r — using last-resort %d",
                  symbol, _FALLBACK_LOT)
        return _FALLBACK_LOT

    def round_to_tick(self, symbol: str, price: float, direction: str = "nearest") -> float:
        """Round `price` to the symbol's tick. direction: 'nearest' | 'up' | 'down'.
        Use 'up' for short-side stops and 'down' for long-side stops so the rounded
        trigger never drifts *into* the position."""
        tick = self.get_tick_size(symbol)
        if not price or tick <= 0:
            return round(float(price or 0), 2)
        q = price / tick
        if direction == "up":
            n = math.ceil(q - 1e-9)
        elif direction == "down":
            n = math.floor(q + 1e-9)
        else:  # nearest
            n = math.floor(q + 0.5)
        return round(n * tick, 2)

    # ── loading ───────────────────────────────────────────────────────────────
    def refresh_if_stale(self) -> None:
        """Load today's scrip master if not already loaded. Daily-cached to disk."""
        with self._lock:
            today = _today_str()
            if self._loaded_date == today and self._by_trd:
                return
            text = self._read_or_download(today)
            if text is None:
                return                              # keep last good map (or empty -> fallbacks)
            self._parse(text)
            self._loaded_date = today

    def _ensure_loaded(self) -> None:
        if self._loaded_date != _today_str() or not self._by_trd:
            self.refresh_if_stale()

    def _lookup(self, symbol: str) -> Optional[dict]:
        self._ensure_loaded()
        key = self._norm(symbol)
        with self._lock:
            rec = self._by_trd.get(key)
            if rec is not None:
                return rec
            return self._by_name.get(key.split("-")[0])   # bare name -> EQ series

    @staticmethod
    def _norm(symbol: str) -> str:
        s = (symbol or "").upper().strip()
        return s[4:] if s.startswith("NSE:") else s

    def _cache_path(self, today: str) -> Path:
        return self._cache_dir / f"scrip_master_nse_cm_{today.replace('-', '')}.csv"

    def _read_or_download(self, today: str) -> Optional[str]:
        p = self._cache_path(today)
        try:
            if p.exists() and p.stat().st_size > 0:
                return p.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            pass
        text = self._download_url(today) or self._download_sdk()
        if text is None:
            log.error("InstrumentMaster: scrip master UNAVAILABLE (URL + SDK both failed) "
                      "— tick lookups fall back to %.2f; ONGC-style 16283 rejections are "
                      "possible until this resolves.", _FALLBACK_TICK)
            return None
        try:
            self._cache_dir.mkdir(parents=True, exist_ok=True)
            p.write_text(text, encoding="utf-8")
        except OSError as e:
            log.warning("InstrumentMaster: could not cache scrip master to %s: %s", p, e)
        return text

    def _download_url(self, today: str) -> Optional[str]:
        url = _SCRIP_URL_TMPL.format(date=today)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "gflt/1.0"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.read().decode("utf-8", errors="ignore")
        except Exception as e:
            log.warning("InstrumentMaster: public scrip-master URL failed (%s): %s", url, e)
            return None

    def _download_sdk(self) -> Optional[str]:
        """Best-effort fallback via the Kotak Neo SDK. Returns CSV text or None.
        Schema varies across SDK versions; if it doesn't match the transformed columns,
        _parse logs and the last-resort tick applies."""
        try:
            client = self._kotak_client
            if client is None:
                from .account_pool import get_pool   # late import: avoid import cycle
                ec = get_pool().get_execution_client()
                client = getattr(ec, "_client", None)
            if client is None or not hasattr(client, "scrip_master"):
                return None
            res = client.scrip_master(exchange_segment="nse_cm")
            if isinstance(res, str):
                if res.startswith("http"):
                    with urllib.request.urlopen(res, timeout=30) as r:
                        return r.read().decode("utf-8", errors="ignore")
                if os.path.exists(res):
                    return Path(res).read_text(encoding="utf-8", errors="ignore")
            if hasattr(res, "to_csv"):                # pandas DataFrame
                return res.to_csv(index=False)
            return None
        except Exception as e:
            log.warning("InstrumentMaster: SDK scrip-master fallback failed: %s", e)
            return None

    def _parse(self, text: str) -> None:
        by_trd: dict[str, dict] = {}
        by_name: dict[str, dict] = {}
        reader = csv.reader(io.StringIO(text))
        try:
            header = [h.strip().rstrip(";").strip() for h in next(reader)]
        except StopIteration:
            return
        idx = {name: i for i, name in enumerate(header)}
        i_trd  = idx.get("pTrdSymbol")
        i_name = idx.get("pSymbolName")
        i_grp  = idx.get("pGroup")
        i_tick = idx.get("dTickSize")
        i_lot  = idx.get("lLotSize")
        i_prec = idx.get("lPrecision")
        if i_trd is None or i_tick is None or i_prec is None:
            log.error("InstrumentMaster: unexpected scrip-master columns: %s", header[:20])
            return
        need = max(i_trd, i_tick, i_prec)
        for row in reader:
            if len(row) <= need:
                continue
            try:
                raw_tick = float(row[i_tick])
                prec_raw = row[i_prec].strip()
                prec = int(float(prec_raw)) if prec_raw not in ("", "-1") else 2
                if prec < 0:
                    prec = 2
                tick = raw_tick / (10 ** prec)
                if i_lot is not None and row[i_lot].strip() not in ("", "-1"):
                    lot = int(float(row[i_lot]))
                else:
                    lot = 1
                if lot <= 0:
                    lot = 1
            except (ValueError, IndexError):
                continue
            if tick <= 0:
                continue
            rec = {"tick": round(tick, 4), "lot": lot}
            trd = row[i_trd].strip().upper()
            if trd:
                by_trd[trd] = rec
            if i_name is not None and i_grp is not None:
                name = row[i_name].strip().upper()
                grp = row[i_grp].strip().upper()
                if name and grp == "EQ":              # canonical cash-equity series
                    by_name[name] = rec
        with self._lock:
            self._by_trd = by_trd
            self._by_name = by_name
        log.warning("InstrumentMaster: loaded %d NSE instruments (ONGC-EQ tick=%s)",
                    len(by_trd), by_trd.get("ONGC-EQ", {}).get("tick"))


# ── module-level singleton (shared by trader.py and kotak_client.py) ──────────
_singleton: Optional[InstrumentMaster] = None
_singleton_lock = threading.Lock()


def get_instrument_master() -> InstrumentMaster:
    global _singleton
    if _singleton is None:
        with _singleton_lock:
            if _singleton is None:
                _singleton = InstrumentMaster(
                    cache_dir=os.getenv("GFLT_SCRIP_CACHE_DIR", "./cache"))
    return _singleton

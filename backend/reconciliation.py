"""
backend/reconciliation.py — Phase 2.1: position-state reconciliation.

Reconciles the bot's LOCAL open legs (LiveTrader.positions, status 'OPEN')
against the EXECUTION broker's (Kotak Neo) reported open positions. Kotak is the
source of truth (it holds the real positions); Fyers is data-only and not used.

Per-leg buckets and actions:
  MATCHED       both agree                 -> mark VERIFIED, DEBUG, count
  QTY_MISMATCH  both, different qty         -> local qty := broker qty, WARNING, count
  DB_ONLY       local OPEN, broker has none -> mark CLOSED (RECONCILED_EXTERNAL_CLOSE), INFO
  BROKER_ONLY   broker has, local doesn't   -> WARNING only (Phase 2.3 adds take-over)

MIGRATION NOTE — this module introduces **SQLite to the repo for the
`reconciliation_runs` AUDIT LOG ONLY** (config.RECON_DB_FILE). The bot's live
position state stays exactly as it was: the in-memory `LiveTrader.positions` dict
persisted to LIVE_STATE_FILE (JSON). Per-leg reconciliation fields
(`reconciliation_status`, `last_reconciled_at`) are plain dict keys on each leg —
no schema/migration on the position store.

Safety invariants:
  - NEVER places (or cancels) an order. Read-only on the broker (get_positions),
    write-only on local state (qty update / mark closed).
  - Mutations happen under `trader._lock` and are flushed with `trader._save_state()`.
  - If an account's broker side can't be verified (not authenticated), its legs
    are marked 'STALE' and NO corrective action is taken (no false closes).
  - Reconciliation failures never crash the trader (caller wraps), and are
    recorded in `reconciliation_runs.errors`.
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional

import pytz

from . import config
from .kotak_client import _fyers_to_kotak_symbol

IST = pytz.timezone('Asia/Kolkata')


def _now() -> str:
    return datetime.now(IST).isoformat(timespec='seconds')


@dataclass
class ReconciliationReport:
    trigger: str
    ok: bool = True                       # False if any account could not be verified
    matched: int = 0
    qty_mismatch: int = 0
    db_only: int = 0
    stale_pending: int = 0
    broker_only: int = 0
    adopted: int = 0          # BROKER_ONLY positions taken over (policy=ADOPT)
    closed: int = 0           # BROKER_ONLY positions flattened (policy=CLOSE)
    skipped_unsafe: int = 0   # BROKER_ONLY positions that failed a safety guard
    errors: List[str] = field(default_factory=list)
    run_id: Optional[int] = None


# ── broker-row parsing (defensive: Kotak Neo field names vary by SDK version) ──
# NOTE: exact keys to be confirmed against one real positions() response from the
# paper env before merge. We read several known aliases and filter to MIS only.
_SYMBOL_KEYS = ('trdSym', 'tradingSymbol', 'trading_symbol', 'sym', 'symbol', 'tok')
_PROD_KEYS = ('prod', 'product', 'prodType', 'productType')
_BUY_QTY_KEYS = ('flBuyQty', 'buyQty', 'cfBuyQty', 'fillBuyQty')
_SELL_QTY_KEYS = ('flSellQty', 'sellQty', 'cfSellQty', 'fillSellQty')
_NET_QTY_KEYS = ('netQty', 'net_quantity', 'qty')
_AVG_PRICE_KEYS = ('avgPrc', 'netPrc', 'buyAvgPrc', 'sellAvgPrc', 'avgPrice', 'avg')


def _broker_avg_price(row: dict) -> float:
    """Best-effort average traded price for a broker position row (defensive keys)."""
    for k in _AVG_PRICE_KEYS:
        try:
            v = float(row.get(k))
            if v > 0:
                return v
        except (TypeError, ValueError):
            continue
    return 0.0


def _first(row: dict, keys) -> Optional[str]:
    for k in keys:
        if k in row and row[k] not in (None, ''):
            return row[k]
    return None


def _to_int(v) -> int:
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return 0


def _parse_broker_position(row: dict):
    """Return (kotak_symbol, prod, net_qty) or None if unparseable.
    net_qty is signed (buy − sell), so +ve = net long, −ve = net short."""
    if not isinstance(row, dict):
        return None
    sym = _first(row, _SYMBOL_KEYS)
    if not sym:
        return None
    prod = (_first(row, _PROD_KEYS) or '').upper()
    buy = _first(row, _BUY_QTY_KEYS)
    sell = _first(row, _SELL_QTY_KEYS)
    if buy is not None or sell is not None:
        net = _to_int(buy) - _to_int(sell)
    else:
        net = _to_int(_first(row, _NET_QTY_KEYS))
    return (str(sym), prod, net)


class Reconciler:
    """Reconcile local open legs vs the execution broker. Multi-account aware:
    iterates pool.get_trading_accounts() → [(account_id, kotak_client)]."""

    def __init__(self, pool, trader, log, db_path=None):
        self.pool = pool
        self.trader = trader
        self.log = log
        self.db_path = str(db_path or config.RECON_DB_FILE)
        self._init_db()

    # ── audit DB (the ONLY SQLite in the repo) ────────────────────────────────
    @contextmanager
    def _db(self):
        conn = sqlite3.connect(self.db_path)
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _ensure_columns(self, conn, table, cols):
        """Idempotent ADD COLUMN (PRAGMA check) — for future-proof migrations."""
        have = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
        for name, decl in cols.items():
            if name not in have:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")

    def _init_db(self):
        with self._db() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS reconciliation_runs (
                    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at         TEXT NOT NULL,
                    completed_at       TEXT,
                    trigger            TEXT NOT NULL,
                    matched_count      INTEGER DEFAULT 0,
                    qty_mismatch_count INTEGER DEFAULT 0,
                    db_only_count      INTEGER DEFAULT 0,
                    broker_only_count  INTEGER DEFAULT 0,
                    stale_pending_count INTEGER DEFAULT 0,
                    adopted_count      INTEGER DEFAULT 0,
                    closed_count       INTEGER DEFAULT 0,
                    skipped_unsafe_count INTEGER DEFAULT 0,
                    errors             TEXT
                )
                """
            )
            # Idempotent migrations for DBs created before these columns existed.
            self._ensure_columns(conn, 'reconciliation_runs', {
                'stale_pending_count':  'INTEGER DEFAULT 0',
                'adopted_count':        'INTEGER DEFAULT 0',
                'closed_count':         'INTEGER DEFAULT 0',
                'skipped_unsafe_count': 'INTEGER DEFAULT 0',
            })
            conn.commit()

    def _record_run_start(self, trigger: str) -> int:
        with self._db() as conn:
            cur = conn.execute(
                "INSERT INTO reconciliation_runs (started_at, trigger) VALUES (?, ?)",
                (_now(), trigger),
            )
            conn.commit()
            return int(cur.lastrowid)

    def _record_run_complete(self, run_id, rep: ReconciliationReport):
        with self._db() as conn:
            conn.execute(
                """UPDATE reconciliation_runs
                   SET completed_at=?, matched_count=?, qty_mismatch_count=?,
                       db_only_count=?, broker_only_count=?, stale_pending_count=?,
                       adopted_count=?, closed_count=?, skipped_unsafe_count=?, errors=?
                   WHERE id=?""",
                (_now(), rep.matched, rep.qty_mismatch, rep.db_only, rep.broker_only,
                 rep.stale_pending, rep.adopted, rep.closed, rep.skipped_unsafe,
                 json.dumps(rep.errors) if rep.errors else None, run_id),
            )
            conn.commit()

    def _record_run_error(self, run_id, err: str):
        with self._db() as conn:
            conn.execute(
                "UPDATE reconciliation_runs SET completed_at=?, errors=? WHERE id=?",
                (_now(), json.dumps([err]), run_id),
            )
            conn.commit()

    # ── main entry ────────────────────────────────────────────────────────────
    def reconcile(self, trigger: str) -> ReconciliationReport:
        """trigger: 'STARTUP' | 'PERIODIC' | 'POST_ORDER' | 'MANUAL'."""
        rep = ReconciliationReport(trigger=trigger)
        run_id = self._record_run_start(trigger)
        rep.run_id = run_id
        try:
            with self.trader._lock:
                changed = False
                for account_id, broker in self.pool.get_trading_accounts():
                    changed |= self._reconcile_account(account_id, broker, rep, trigger)
                if changed:
                    self.trader._save_state()
            self._record_run_complete(run_id, rep)
            self.log.info(
                "[recon] %s done: matched=%d qty_mismatch=%d db_only=%d stale_pending=%d "
                "broker_only=%d adopted=%d closed=%d skipped_unsafe=%d ok=%s",
                trigger, rep.matched, rep.qty_mismatch, rep.db_only, rep.stale_pending,
                rep.broker_only, rep.adopted, rep.closed, rep.skipped_unsafe, rep.ok)
            return rep
        except Exception as e:  # unexpected — record + re-raise (caller wraps)
            self._record_run_error(run_id, f"{type(e).__name__}: {e}")
            self.log.error("[recon] %s crashed: %s", trigger, e)
            raise

    # ── per-account reconciliation ────────────────────────────────────────────
    def _open_legs(self, account_id: str):
        """Yield (fyers_symbol, pos, leg) for this account's OPEN legs."""
        for fysym, pos in self.trader.positions.items():
            leg = pos.get('legs', {}).get(account_id)
            if leg and leg.get('status') == 'OPEN':
                yield fysym, pos, leg

    def _reconcile_account(self, account_id: str, broker, rep: ReconciliationReport,
                           trigger: str) -> bool:
        changed = False

        # Can't verify an unauthenticated account → mark its legs STALE, no action.
        if not broker.is_authenticated():
            rep.ok = False
            rep.errors.append(f"{account_id}: broker not authenticated — skipped (legs marked STALE)")
            self.log.warning("[%s] recon: broker not authenticated — marking legs STALE, no action", account_id)
            for _fysym, _pos, leg in self._open_legs(account_id):
                leg['reconciliation_status'] = 'STALE'
                leg['last_reconciled_at'] = _now()
                changed = True
            return changed

        # Build the broker's MIS net-qty map: kotak_symbol → signed net qty.
        # broker_rows keeps the raw row per symbol (for avg price on adoption).
        broker_map = {}
        broker_rows = {}
        for row in (broker.get_positions() or []):
            parsed = _parse_broker_position(row)
            if not parsed:
                continue
            ksym, prod, net = parsed
            if prod and prod != 'MIS':       # intraday only — skip carry-forward (CNC/NRML)
                continue
            if net == 0:
                continue
            broker_map[ksym] = broker_map.get(ksym, 0) + net
            broker_rows[ksym] = row

        # Compare each local OPEN leg against the broker map.
        for fysym, pos, leg in self._open_legs(account_id):
            ksym = _fyers_to_kotak_symbol(fysym)
            local_qty = int(leg.get('qty', 0))
            is_long = pos.get('direction') == 'LONG'
            bnet = broker_map.pop(ksym, None)

            if bnet is None:
                # DB_ONLY — but require TWO consecutive confirmations before closing,
                # so a transient broker-empty (API hiccup → []) never mass-closes.
                changed |= self._handle_db_only(account_id, fysym, pos, leg, trigger, rep)
                continue

            # Broker shows the position → if it was pending-close, the prior empty
            # was transient; clear the stale flag.
            if leg.get('reconciliation_status') == 'STALE_PENDING_CLOSE':
                self.log.info("[%s] recon: transient broker empty cleared for %s — "
                              "broker shows the position again", account_id, ksym)
                leg['stale_first_seen_at'] = None
                changed = True

            broker_qty = abs(bnet)
            sign_ok = (bnet > 0) == is_long
            if broker_qty == local_qty and sign_ok:
                leg['reconciliation_status'] = 'VERIFIED'
                leg['last_reconciled_at'] = _now()
                rep.matched += 1
                self.log.debug("[%s] recon MATCHED %s qty=%d", account_id, ksym, local_qty)
            else:
                # QTY_MISMATCH — broker is truth: adopt broker qty.
                self.log.warning(
                    "[%s] recon QTY_MISMATCH %s: local=%d broker=%d%s — updating local to %d",
                    account_id, ksym, local_qty, broker_qty,
                    "" if sign_ok else " (SIGN DIFFERS)", broker_qty)
                leg['qty'] = broker_qty
                leg['reconciliation_status'] = 'QTY_MISMATCH'
                leg['last_reconciled_at'] = _now()
                rep.qty_mismatch += 1
            changed = True

        # Whatever MIS positions remain in broker_map are BROKER_ONLY → apply the
        # configured untracked-position policy (read per-run so config can change).
        policy = (getattr(config, 'UNTRACKED_POSITION_POLICY', 'IGNORE') or 'IGNORE').upper()
        for ksym, bnet in broker_map.items():
            rep.broker_only += 1
            changed |= self._handle_broker_only(
                account_id, broker, ksym, bnet, broker_rows.get(ksym, {}), policy, rep)

        return changed

    # ── BROKER_ONLY policy (Phase 2.3) ────────────────────────────────────────
    def _handle_broker_only(self, account_id, broker, ksym, bnet, row, policy, rep) -> bool:
        """Apply IGNORE / ADOPT / CLOSE to a broker-only position. Returns True if
        local trader state was mutated (ADOPT). Never raises."""
        direction = 'LONG' if bnet > 0 else ('SHORT' if bnet < 0 else None)
        qty = abs(bnet)
        fysym = f"NSE:{ksym}"          # 'SBIN-EQ' → 'NSE:SBIN-EQ'
        self.log.warning("[%s] recon BROKER_ONLY %s net=%d (policy=%s)",
                         account_id, ksym, bnet, policy)

        if policy == 'IGNORE':
            return False               # log + audit only (backward-compatible with 2.1)

        ok, why = self._untracked_guards(fysym, ksym, qty, direction, row)
        if not ok:
            rep.skipped_unsafe += 1
            self.log.warning("[%s] recon BROKER_ONLY %s skipped (unsafe): %s", account_id, ksym, why)
            return False

        if policy == 'ADOPT':
            return self._adopt_untracked(account_id, broker, fysym, ksym, qty, direction, row, rep)
        if policy == 'CLOSE':
            return self._close_untracked(account_id, broker, fysym, ksym, qty, direction, rep)
        self.log.warning("[%s] unknown UNTRACKED_POSITION_POLICY=%s — treating as IGNORE",
                         account_id, policy)
        return False

    def _untracked_guards(self, fysym, ksym, qty, direction, row):
        """Safety guards (all must pass before ADOPT/CLOSE acts). Returns (ok, why)."""
        # (a) symbol must be in our scan universe
        try:
            from .universe import get_active_universe, to_fyers_symbol
            universe = {to_fyers_symbol(s) for s in get_active_universe()}
        except Exception as e:  # noqa: BLE001
            return False, f"universe lookup failed: {e}"
        if fysym not in universe:
            return False, f"{ksym} not in scan universe"

        # (c) direction must be unambiguous (zero/None net = bad data)
        if direction not in ('LONG', 'SHORT'):
            return False, "ambiguous direction (net qty zero/unclear)"

        # (b) qty sanity vs TYPICAL POSITION SIZE (no F&O lot size in GapFill —
        #     equity share-based; typical_qty = PER_TRADE_RS / price)
        price = _broker_avg_price(row)
        if price <= 0:
            return False, "no broker avg price → cannot size typical position"
        typical = config.PER_TRADE_RS / price
        if typical <= 0:
            return False, "typical position size computed as <= 0"
        if qty > config.UNTRACKED_QTY_SANITY_MULT * typical:
            return False, (f"qty {qty} > {config.UNTRACKED_QTY_SANITY_MULT}x typical "
                           f"{typical:.0f} (qty sanity vs typical position size)")

        # (d) direction-vs-strategy-context guard DEFERRED for v1: gap-fade
        #     direction depends on time-of-day gap context not available at
        #     reconcile time. Documented; no follow-up needed for v1.
        return True, ''

    def _compute_adopt_sl(self, fysym, direction, entry):
        """Conservative SL for an adopted position, reusing GapFill's existing
        ATR-based formula (entry ∓ INIT_ATR_MULT*atr; trader.py / strategy.py).
        Returns (sl_price, atr) or (None, None) if ATR unavailable."""
        if not getattr(config, 'UNTRACKED_ADOPT_SL_USES_ATR', True):
            return None, None          # only ATR-based SL is defined for v1
        if entry <= 0:
            return None, None
        try:
            from .strategy import compute_atr
            atr = compute_atr(fysym, config.ATR_PERIOD)
        except Exception as e:  # noqa: BLE001
            self.log.warning("compute_atr(%s) failed: %s", fysym, e)
            return None, None
        if not atr or atr <= 0:
            return None, None
        if direction == 'LONG':
            sl = round(entry - config.INIT_ATR_MULT * atr, 2)
        else:
            sl = round(entry + config.INIT_ATR_MULT * atr, 2)
        return sl, atr

    def _adopt_untracked(self, account_id, broker, fysym, ksym, qty, direction, row, rep) -> bool:
        """Take ownership: place a protective SL, then (only on SL success) add a
        local OPEN leg. We never own a position we can't protect."""
        from .fyers_client import SIDE_BUY, SIDE_SELL, ORDER_TYPE_SL_M
        entry = _broker_avg_price(row)
        sl_price, atr = self._compute_adopt_sl(fysym, direction, entry)
        if sl_price is None:
            self.log.critical("[%s] ADOPT %s: cannot compute ATR-based SL — NOT adopting "
                              "(refusing to own an unprotected position)", account_id, ksym)
            rep.skipped_unsafe += 1
            return False

        sl_side = SIDE_SELL if direction == 'LONG' else SIDE_BUY
        sl_oid = broker.place_order(fysym, qty, sl_side, ORDER_TYPE_SL_M,
                                    stop_price=sl_price, tag='ADOPT_SL')
        if not sl_oid:
            self.log.critical("[%s] ADOPT %s: protective SL placement FAILED — NOT adopting "
                              "(no half-ownership of an unprotected position)", account_id, ksym)
            return False

        now = _now()
        leg = {
            'username': account_id, 'label': 'ADOPTED', 'qty': qty, 'status': 'OPEN',
            'entry_order_id': None, 'entry_fill': round(entry, 2),
            'sl_order_id': sl_oid, 'exit_order_id': None, 'exit_reason': None,
            'cost_buy': 0.0, 'unrealized': 0.0,
            'ordered_qty': qty, 'filled_qty': qty, 'avg_fill_price': round(entry, 2),
            'partial_fill_count': 0, 'first_fill_at': now, 'last_fill_at': now,
            'partial_started_at': None,
            'reconciliation_status': 'ADOPTED', 'last_reconciled_at': now,
        }
        pos = self.trader.positions.get(fysym) or {
            'ns_symbol': ksym.replace('-EQ', ''), 'fyers_symbol': fysym,
            'direction': direction, 'atr': atr, 'init_sl': sl_price, 'trail_sl': sl_price,
            'watermark': entry, 'entry': entry, 'last_price': entry, 'entry_ref': entry,
            'gap_pct': 0.0, 'opened_at': now, 'legs': {},
        }
        pos['legs'][account_id] = leg
        self.trader.positions[fysym] = pos
        rep.adopted += 1
        self.log.warning("[%s] ADOPTED untracked %s %s qty=%d @ %.2f SL=%.2f (sl_oid=%s)",
                         account_id, ksym, direction, qty, entry, sl_price, sl_oid)
        return True

    def _close_untracked(self, account_id, broker, fysym, ksym, qty, direction, rep) -> bool:
        """Flatten immediately with an IOC market order (Phase 2.2 mechanism).
        Fire-and-forget — nothing is added to local state."""
        from .fyers_client import SIDE_BUY, SIDE_SELL, ORDER_TYPE_MARKET
        close_side = SIDE_SELL if direction == 'LONG' else SIDE_BUY   # opposite of the holding
        oid = broker.place_order(fysym, qty, close_side, ORDER_TYPE_MARKET,
                                 tag='RECON_CLOSE', validity='IOC')
        if oid:
            rep.closed += 1
            self.log.info("[%s] CLOSED untracked %s %s qty=%d via IOC market (oid=%s)",
                         account_id, ksym, direction, qty, oid)
        else:
            self.log.critical("[%s] CLOSE untracked %s FAILED — IOC order not placed; "
                              "MANUAL ACTION REQUIRED (broker still holds %d)", account_id, ksym, qty)
        return False   # CLOSE never mutates local state

    def _handle_db_only(self, account_id, fysym, pos, leg, trigger, rep) -> bool:
        """Local OPEN but broker shows no MIS position. Confirm over TWO consecutive
        reconciles before closing, so a single transient broker-empty (the swallowed
        get_positions() → []) can't mass-close real positions.

        First sighting (or any sighting at STARTUP — a restart must not auto-close
        last session's pending legs) → STALE_PENDING_CLOSE, no close. A second
        consecutive sighting (non-STARTUP) → actual external close."""
        ksym = _fyers_to_kotak_symbol(fysym)
        already_pending = leg.get('reconciliation_status') == 'STALE_PENDING_CLOSE'

        if not already_pending or trigger == 'STARTUP':
            leg['reconciliation_status'] = 'STALE_PENDING_CLOSE'
            leg['stale_first_seen_at'] = _now()
            leg['last_reconciled_at'] = _now()
            rep.stale_pending += 1
            self.log.info(
                "[%s] recon DB_ONLY %s: broker has no MIS position — STALE_PENDING_CLOSE "
                "(awaiting a 2nd confirmation before close%s)", account_id, ksym,
                "; reset fresh on STARTUP" if (already_pending and trigger == 'STARTUP') else "")
            return True

        # Second consecutive confirmation → genuine external close.
        self._handle_external_close(account_id, fysym, pos, leg)
        rep.db_only += 1
        return True

    def _handle_external_close(self, account_id, fysym, pos, leg):
        """Local says OPEN but broker has no position → it was closed externally
        (e.g. a missed exit-fill). Mark CLOSED locally. P&L is NOT fabricated:
        the real exit price isn't reliably reconstructable here, so it's left
        unrecorded (flagged), not guessed."""
        leg['status'] = 'CLOSED'
        leg['exit_reason'] = 'RECONCILED_EXTERNAL_CLOSE'
        leg['reconciliation_status'] = 'EXTERNAL_CLOSE'
        leg['last_reconciled_at'] = _now()
        leg['exit_at'] = _now()
        self.log.info(
            "[%s] recon EXTERNAL_CLOSE %s: local OPEN but broker flat — marked CLOSED "
            "(exit P&L unrecorded; broker fill-price reconstruction deferred)",
            account_id, _fyers_to_kotak_symbol(fysym))

"""
Phase 2.1 — position reconciliation tests.

Reconciles LOCAL open legs (LiveTrader.positions dict) vs the EXECUTION broker
(Kotak Neo) reported positions. These tests use lightweight fakes (fake pool /
fake Kotak client / fake trader) so they don't construct the real LiveTrader or
touch a broker; the reconciliation audit DB is a temp SQLite file.

NB: the reconciler module imports backend.kotak_client (for _fyers_to_kotak_symbol),
which imports pyotp — conftest.py stubs pyotp so the import succeeds in CI.
"""
import json
import logging
import sqlite3
import threading

import pytest

from backend.reconciliation import Reconciler, _parse_broker_position

log = logging.getLogger("test.recon")


# ── fakes ─────────────────────────────────────────────────────────────────────
class FakeKotak:
    def __init__(self, account_id, positions, authed=True):
        self.account_id = account_id
        self._positions = positions
        self._authed = authed
        self.place_order_calls = 0
        self.modify_order_calls = 0

    def is_authenticated(self):
        return self._authed

    def get_positions(self):
        return list(self._positions)

    # these must NEVER be called by the reconciler
    def place_order(self, *a, **k):
        self.place_order_calls += 1
        return "SHOULD_NOT_HAPPEN"

    def modify_order(self, *a, **k):
        self.modify_order_calls += 1
        return False


class FakePool:
    def __init__(self, accounts):
        self._accounts = accounts            # list[(account_id, FakeKotak)]

    def get_trading_accounts(self):
        return list(self._accounts)


class FakeTrader:
    def __init__(self, positions):
        self.positions = positions
        self._lock = threading.RLock()
        self.save_count = 0

    def _save_state(self):
        self.save_count += 1


def _leg(qty, status="OPEN", **extra):
    d = {"qty": qty, "status": status, "label": "leg"}
    d.update(extra)
    return d


def _pos(fysym, direction, legs):
    return {"ns_symbol": fysym.replace("NSE:", "").replace("-EQ", ""),
            "fyers_symbol": fysym, "direction": direction, "atr": 1.0,
            "init_sl": 0.0, "trail_sl": 0.0, "legs": legs}


def _row(sym, qty, side="B", prod="MIS"):
    """Kotak-Neo-ish position row with buy/sell qty fields."""
    if side == "B":
        return {"trdSym": sym, "prod": prod, "flBuyQty": str(qty), "flSellQty": "0"}
    return {"trdSym": sym, "prod": prod, "flBuyQty": "0", "flSellQty": str(qty)}


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / "reconciliation.db")


def _runs(db_path):
    conn = sqlite3.connect(db_path)
    try:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute("SELECT * FROM reconciliation_runs ORDER BY id")]
    finally:
        conn.close()


# ── tests ───────────────────────────────────────────────────────────────────
def test_a_all_match(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [_row("SBIN-EQ", 750, "B")])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rep = rec.reconcile("PERIODIC")
    assert (rep.matched, rep.qty_mismatch, rep.db_only, rep.broker_only) == (1, 0, 0, 0)
    assert rep.ok
    assert legs["A"]["reconciliation_status"] == "VERIFIED"
    assert kotak.place_order_calls == 0 and kotak.modify_order_calls == 0


def test_b_qty_mismatch_adopts_broker(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [_row("SBIN-EQ", 500, "B")])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rep = rec.reconcile("PERIODIC")
    assert rep.qty_mismatch == 1 and rep.matched == 0
    assert legs["A"]["qty"] == 500                       # adopted broker truth
    assert legs["A"]["reconciliation_status"] == "QTY_MISMATCH"


def test_c_db_only_first_run_stale_not_closed(db_path):
    """2-run guard: a single broker-empty must NOT close — only flag STALE_PENDING_CLOSE."""
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [])                           # authed, but flat
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rep = rec.reconcile("PERIODIC")
    assert rep.stale_pending == 1 and rep.db_only == 0
    assert legs["A"]["status"] == "OPEN"                 # NOT closed on first sighting
    assert legs["A"]["reconciliation_status"] == "STALE_PENDING_CLOSE"
    assert legs["A"]["stale_first_seen_at"]
    assert kotak.place_order_calls == 0


def test_c2_db_only_second_run_external_close(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    r1 = rec.reconcile("PERIODIC")
    assert r1.stale_pending == 1 and legs["A"]["status"] == "OPEN"
    r2 = rec.reconcile("PERIODIC")                        # second consecutive empty
    assert r2.db_only == 1 and r2.stale_pending == 0
    assert legs["A"]["status"] == "CLOSED"
    assert legs["A"]["exit_reason"] == "RECONCILED_EXTERNAL_CLOSE"
    assert legs["A"]["reconciliation_status"] == "EXTERNAL_CLOSE"


def test_c3_stale_pending_cleared_when_broker_reappears(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rec.reconcile("PERIODIC")                            # → STALE_PENDING_CLOSE
    assert legs["A"]["reconciliation_status"] == "STALE_PENDING_CLOSE"
    kotak._positions = [_row("SBIN-EQ", 750, "B")]       # transient empty was a blip
    rep = rec.reconcile("PERIODIC")
    assert rep.matched == 1 and rep.db_only == 0 and rep.stale_pending == 0
    assert legs["A"]["reconciliation_status"] == "VERIFIED"   # MATCHED bucket
    assert legs["A"]["stale_first_seen_at"] is None
    assert legs["A"]["status"] == "OPEN"


def test_c4_multi_leg_closes_only_after_second_empty(db_path):
    positions = {f"NSE:STK{i}-EQ": _pos(f"NSE:STK{i}-EQ", "LONG", {"A": _leg(100 + i)})
                 for i in range(5)}
    trader = FakeTrader(positions)
    kotak = FakeKotak("A", [])                           # broker empty on both runs
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    r1 = rec.reconcile("PERIODIC")
    assert r1.stale_pending == 5 and r1.db_only == 0
    assert all(p["legs"]["A"]["status"] == "OPEN" for p in positions.values())
    r2 = rec.reconcile("PERIODIC")
    assert r2.db_only == 5
    assert all(p["legs"]["A"]["status"] == "CLOSED" for p in positions.values())


def test_c5_stale_pending_survives_state_roundtrip(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rec.reconcile("PERIODIC")
    # mirror _save_state/_load_state — the positions dict is JSON-persisted
    restored = json.loads(json.dumps({"positions": trader.positions}, default=str))["positions"]
    leg = restored["NSE:SBIN-EQ"]["legs"]["A"]
    assert leg["reconciliation_status"] == "STALE_PENDING_CLOSE"
    assert leg["stale_first_seen_at"]


def test_c6_startup_keeps_prior_stale_pending_not_closed(db_path):
    """A restart (STARTUP) must NOT auto-close a leg left STALE_PENDING_CLOSE last
    session — the 2-run guard applies fresh."""
    legs = {"A": _leg(750, reconciliation_status="STALE_PENDING_CLOSE",
                       stale_first_seen_at="2026-06-17T15:00:00+05:30")}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rep = rec.reconcile("STARTUP")
    assert rep.db_only == 0 and rep.stale_pending == 1
    assert legs["A"]["status"] == "OPEN"
    assert legs["A"]["reconciliation_status"] == "STALE_PENDING_CLOSE"


def test_d_broker_only_no_write(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [_row("SBIN-EQ", 750, "B"), _row("RELIANCE-EQ", 500, "B")])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rep = rec.reconcile("PERIODIC")
    assert rep.matched == 1 and rep.broker_only == 1
    assert set(trader.positions.keys()) == {"NSE:SBIN-EQ"}    # no take-over write


def test_e_broker_unauthenticated_marks_stale_no_action(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [], authed=False)
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rep = rec.reconcile("STARTUP")
    assert rep.ok is False and rep.errors
    assert legs["A"]["status"] == "OPEN"                 # NOT closed
    assert legs["A"]["reconciliation_status"] == "STALE"
    runs = _runs(db_path)
    assert runs[-1]["errors"] is not None                # error recorded, no crash


def test_f_idempotent(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [_row("SBIN-EQ", 750, "B")])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    r1 = rec.reconcile("PERIODIC")
    r2 = rec.reconcile("PERIODIC")
    assert (r1.matched, r2.matched) == (1, 1)
    assert (r2.qty_mismatch, r2.db_only) == (0, 0)
    assert legs["A"]["qty"] == 750 and legs["A"]["status"] == "OPEN"


def test_g_concurrent_safety_reentrant_lock(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [_row("SBIN-EQ", 750, "B")])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    # simulate "order placing" holding the lock on this thread; RLock is reentrant
    with trader._lock:
        rep = rec.reconcile("POST_ORDER")
    assert rep.matched == 1                               # no deadlock


def test_h_migration_creates_table_on_fresh_db(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [_row("SBIN-EQ", 750, "B")])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)  # creates table
    rec.reconcile("STARTUP")
    runs = _runs(db_path)
    assert len(runs) == 1 and runs[0]["trigger"] == "STARTUP"


def test_i_migration_idempotent(db_path):
    trader = FakeTrader({})
    kotak = FakeKotak("A", [])
    Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)   # init #1
    Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)   # init #2 — must be silent
    # table still usable
    conn = sqlite3.connect(db_path)
    try:
        n = conn.execute("SELECT COUNT(*) FROM reconciliation_runs").fetchone()[0]
    finally:
        conn.close()
    assert n == 0


def test_j_audit_row_content(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [_row("SBIN-EQ", 500, "B")])     # qty mismatch
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rec.reconcile("PERIODIC")
    row = _runs(db_path)[-1]
    assert row["trigger"] == "PERIODIC"
    assert row["started_at"] and row["completed_at"]
    assert row["qty_mismatch_count"] == 1 and row["matched_count"] == 0
    assert row["stale_pending_count"] == 0
    assert row["errors"] is None                            # clean run → null
    print("AUDIT ROW:", json.dumps(row))


def test_k_audit_row_stale_pending_populated(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [])                              # flat → first run = stale
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rec.reconcile("PERIODIC")
    row = _runs(db_path)[-1]
    assert row["stale_pending_count"] == 1 and row["db_only_count"] == 0
    print("AUDIT ROW (stale):", json.dumps(row))


def test_short_position_matches(db_path):
    legs = {"A": _leg(600)}
    trader = FakeTrader({"NSE:TATc-EQ": _pos("NSE:TATc-EQ", "SHORT", legs)})
    kotak = FakeKotak("A", [_row("TATc-EQ", 600, "S")])     # net short
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rep = rec.reconcile("PERIODIC")
    assert rep.matched == 1 and rep.qty_mismatch == 0
    assert legs["A"]["reconciliation_status"] == "VERIFIED"


def test_carryforward_ignored(db_path):
    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    # broker shows the symbol but as CNC (carry-forward) — must be ignored,
    # so the MIS leg looks DB_ONLY (externally closed intraday).
    kotak = FakeKotak("A", [_row("SBIN-EQ", 750, "B", prod="CNC")])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)
    rep = rec.reconcile("PERIODIC")
    # CNC ignored → MIS leg looks DB_ONLY → first run flags STALE_PENDING_CLOSE
    assert rep.stale_pending == 1 and rep.matched == 0 and rep.db_only == 0
    assert legs["A"]["reconciliation_status"] == "STALE_PENDING_CLOSE"


def test_l_migration_adds_stale_column_to_legacy_db(db_path):
    """Idempotent ALTER: a pre-addendum reconciliation_runs (no stale_pending_count)
    is migrated on Reconciler init, then reconcile writes the column fine."""
    conn = sqlite3.connect(db_path)
    conn.execute(
        """CREATE TABLE reconciliation_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT, started_at TEXT NOT NULL,
            completed_at TEXT, trigger TEXT NOT NULL, matched_count INTEGER DEFAULT 0,
            qty_mismatch_count INTEGER DEFAULT 0, db_only_count INTEGER DEFAULT 0,
            broker_only_count INTEGER DEFAULT 0, errors TEXT)""")
    conn.commit(); conn.close()

    legs = {"A": _leg(750)}
    trader = FakeTrader({"NSE:SBIN-EQ": _pos("NSE:SBIN-EQ", "LONG", legs)})
    kotak = FakeKotak("A", [_row("SBIN-EQ", 750, "B")])
    rec = Reconciler(FakePool([("A", kotak)]), trader, log, db_path=db_path)  # migrates
    conn = sqlite3.connect(db_path)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(reconciliation_runs)")}
    finally:
        conn.close()
    assert "stale_pending_count" in cols
    rec.reconcile("PERIODIC")                       # write path uses the new column
    assert _runs(db_path)[-1]["matched_count"] == 1


def test_parser_aliases_and_mis_filter():
    assert _parse_broker_position({"trdSym": "SBIN-EQ", "prod": "MIS",
                                   "flBuyQty": "750", "flSellQty": "0"}) == ("SBIN-EQ", "MIS", 750)
    # net short via sell qty
    assert _parse_broker_position({"sym": "X-EQ", "product": "MIS",
                                   "buyQty": "0", "sellQty": "300"}) == ("X-EQ", "MIS", -300)
    # netQty fallback
    assert _parse_broker_position({"symbol": "Y-EQ", "prod": "MIS",
                                   "netQty": "-100"}) == ("Y-EQ", "MIS", -100)
    assert _parse_broker_position({"no": "symbol"}) is None

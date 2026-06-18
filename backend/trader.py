"""
LiveTrader — multi-account Fyers MIS order execution engine.

Position lifecycle per symbol per account leg:
  PENDING_ENTRY → entry market order placed, waiting fill
  OPEN          → entry filled; trail SL monitored via WS ticks (software SL)
  CLOSING       → market exit order placed (trail crossed / force-exit)
  CLOSED        → exit filled, P&L recorded

Multi-account:
  - Scan picks are shared (one scan, same symbols for all accounts)
  - Entry + exit orders are placed independently on each enabled+authenticated account
  - Each account has its own qty (based on its margin_per_stock × leverage)
  - P&L is tracked per account; aggregated totals also available

Position dict structure:
  positions[fyers_symbol] = {
    # Shared strategy fields
    'ns_symbol', 'fyers_symbol', 'direction', 'gap_pct', 'prev_close',
    'atr', 'init_sl', 'trail_sl', 'watermark', 'last_price', 'opened_at',
    # Per-account legs
    'legs': {
      username: {
        'label', 'qty', 'per_trade_rs', 'status',
        'entry_order_id', 'entry_fill',
        'exit_order_id', 'exit_reason',
        'cost_buy', 'unrealized',
      }
    }
  }

pending_entries:
  {entry_order_id: {'username': ..., 'fyers_symbol': ...}}

closed_today / session_pnl: keyed by username
"""
from __future__ import annotations
import json, logging, os, threading, time
from datetime import datetime
from typing import Callable, Dict, List, Optional

import pytz

from . import config
from .account_pool import get_pool
from .reconciliation import Reconciler
from .fyers_client import SIDE_BUY, SIDE_SELL, ORDER_TYPE_MARKET, ORDER_TYPE_SL_M, ORDER_TYPE_LIMIT
from .strategy import scan_picks, update_trail

log = logging.getLogger(__name__)
IST = pytz.timezone('Asia/Kolkata')


def _hhmm() -> int:
    n = datetime.now(IST)
    return n.hour * 100 + n.minute


def _is_trading_day() -> bool:
    """False on weekends and configured NSE holidays."""
    now = datetime.now(IST)
    if now.weekday() >= 5:          # 5=Sat, 6=Sun
        return False
    if now.date().isoformat() in config.NSE_HOLIDAYS:
        return False
    return True


# ── Cost calculator ───────────────────────────────────────────────────────────
def _calc_costs(side: str, price: float, qty: int) -> float:
    turnover  = price * qty
    brokerage = min(turnover * config.BROKERAGE_PCT, config.BROKERAGE_CAP)
    stt       = turnover * config.STT_INTRADAY_SELL if side == 'SELL' else 0.0
    txn       = turnover * config.TXN_PCT
    sebi      = turnover * (config.SEBI_PER_CRORE / 1e7)
    stamp     = turnover * config.STAMP_DUTY_BUY   if side == 'BUY'  else 0.0
    gst       = (brokerage + txn + sebi) * config.GST_PCT
    return round(brokerage + stt + txn + sebi + stamp + gst, 2)


def _gross_pnl(direction: str, entry: float, exit_price: float, qty: int) -> float:
    if direction == 'LONG':
        return round((exit_price - entry) * qty, 2)
    else:
        return round((entry - exit_price) * qty, 2)


def _round_to_tick(price: float) -> float:
    """Round price to the nearest NSE equity tick size (₹0.05)."""
    tick_size = 0.05
    return round(round(price / tick_size) * tick_size, 2)


# ── Tick integrity guard ──────────────────────────────────────────────────────
def _tick_is_bad(pos: dict, ltp: float) -> bool:
    entry = pos.get('entry_ref')   # representative fill for tick guard
    wh_pc = pos.get('prev_close')
    if entry and entry > 0:
        if abs((ltp - entry) / entry) > config.TICK_INSANE_ENTRY_PCT:
            log.warning("Bad tick %s: ltp=%.2f entry_ref=%.2f (%.1f%% — entry guard)",
                        pos.get('ns_symbol'), ltp, entry,
                        abs((ltp - entry) / entry) * 100)
            return True
    if wh_pc and wh_pc > 0:
        if abs((ltp - wh_pc) / wh_pc) > config.TICK_INSANE_WHOUSE_PCT:
            log.warning("Bad tick %s: ltp=%.2f wh_pc=%.2f (%.1f%% — warehouse guard)",
                        pos.get('ns_symbol'), ltp, wh_pc,
                        abs((ltp - wh_pc) / wh_pc) * 100)
            return True
    return False


# ── LiveTrader ────────────────────────────────────────────────────────────────
class LiveTrader:

    def __init__(self):
        self.state: str = 'IDLE'
        # positions[fyers_symbol] = position dict with 'legs' sub-dict
        self.positions: Dict[str, dict] = {}
        # pending_entries[order_id] = {'username': ..., 'fyers_symbol': ...}
        self.pending_entries: Dict[str, dict] = {}
        # closed_today[username] = [closed_position_dicts]
        self.closed_today: Dict[str, List[dict]] = {}
        # session_pnl[username] = float
        self.session_pnl: Dict[str, float] = {}
        self.last_scan_date: Optional[str]       = None
        self.last_force_exit_date: Optional[str] = None
        self.breaker_tripped: bool               = False
        self.breaker_tripped_at: Optional[str]   = None
        self.broadcast: Optional[Callable]       = None
        # Reentrant lock — several locked methods call other locked methods
        # (e.g. poll → _check_exit_fills → _record_close_leg) on the same thread.
        self._lock = threading.RLock()
        # EOD trade-file finalisation (written only after exits actually fill)
        self._eod_write_pending = False
        self.last_trades_written_date: Optional[str] = None
        # Auto mode: hands-off daily login + warehouse refresh + arm
        self.auto_mode: bool = False
        self.last_auto_login_date: Optional[str] = None
        
        # Auto-login polling state
        self.last_login_check_time: float = 0.0
        self.consecutive_login_failures: int = 0
        self.login_backoff_until: float = 0.0

        # ── Reconciliation (Phase 2.1) ─────────────────────────────────────────
        # recon_state gates ORDER PLACEMENT only — orthogonal to the trading
        # state machine. 'READY' allows entries; 'RECON_FAILED' blocks them until
        # a successful STARTUP/MANUAL reconcile (fail-safe, not fail-dead).
        self.recon_state: str = 'READY'
        self._last_reconcile: float = 0.0
        self._startup_recon_done: bool = False

        self._load_state()
        self.reconciler = Reconciler(get_pool(), self, log)

    # ── State persistence ─────────────────────────────────────────────────────
    def _save_state(self):
        try:
            with self._lock:
                payload = {
                    'state':                self.state,
                    'positions':            self.positions,
                    'pending_entries':      self.pending_entries,
                    'closed_today':         self.closed_today,
                    'session_pnl':          self.session_pnl,
                    'last_scan_date':       self.last_scan_date,
                    'last_force_exit_date': self.last_force_exit_date,
                    'breaker_tripped':      self.breaker_tripped,
                    'breaker_tripped_at':   self.breaker_tripped_at,
                    'last_trades_written_date': self.last_trades_written_date,
                    'auto_mode':            self.auto_mode,
                    'last_auto_login_date': self.last_auto_login_date,
                    'recon_state':          self.recon_state,
                }
                # Serialise while holding the lock so we never snapshot a dict
                # that another thread is structurally mutating.
                blob = json.dumps(payload, indent=2, default=str)
            # Atomic write: a crash mid-write must never corrupt the state file.
            tmp = config.LIVE_STATE_FILE.with_suffix('.json.tmp')
            tmp.write_text(blob, encoding='utf-8')
            os.replace(tmp, config.LIVE_STATE_FILE)
        except Exception as e:
            log.warning("_save_state failed: %s", e)

    def _load_state(self):
        if not config.LIVE_STATE_FILE.exists():
            return
        try:
            d = json.loads(config.LIVE_STATE_FILE.read_text(encoding='utf-8'))
            self.state                = d.get('state', 'IDLE')
            self.positions            = d.get('positions', {})
            self.pending_entries      = d.get('pending_entries', {})
            self.closed_today         = d.get('closed_today', {})
            self.session_pnl          = d.get('session_pnl', {})
            self.last_scan_date       = d.get('last_scan_date')
            self.last_force_exit_date = d.get('last_force_exit_date')
            self.breaker_tripped      = d.get('breaker_tripped', False)
            self.breaker_tripped_at   = d.get('breaker_tripped_at')
            self.last_trades_written_date = d.get('last_trades_written_date')
            self.auto_mode            = d.get('auto_mode', False)
            self.last_auto_login_date = d.get('last_auto_login_date')
            self.recon_state          = d.get('recon_state', 'READY')
            total_pos = len(self.positions)
            total_cl  = sum(len(v) for v in self.closed_today.values())
            log.info("Restored live state: %s, %d symbols, %d closed",
                     self.state, total_pos, total_cl)
        except Exception as e:
            log.warning("_load_state failed: %s", e)

    # ── Auto mode ─────────────────────────────────────────────────────────────
    def set_auto_mode(self, enabled: bool):
        self.auto_mode = bool(enabled)
        log.info("AUTO mode %s", "ENABLED" if self.auto_mode else "DISABLED")
        self._save_state()

    def auto_tick(self):
        """Called every background-loop iteration. When auto mode is on, performs
        the once-a-day warehouse refresh and 1-minute interval login checks."""
        if not self.auto_mode or not _is_trading_day():
            return
            
        hhmm = _hhmm()
        today = datetime.now(IST).date().isoformat()
        pool = get_pool()

        # 1. 1-minute interval login check between AUTO_LOGIN_HHMM and 16:00
        if config.AUTO_LOGIN_HHMM <= hhmm <= 1600:
            now_ts = time.time()
            if now_ts >= self.login_backoff_until and (now_ts - self.last_login_check_time >= 60):
                self.last_login_check_time = now_ts
                
                # Check if we need a fresh daily token
                needs_daily_login = (self.last_auto_login_date != today)
                
                # Try to log in if not fully authenticated OR it's a new day
                if not pool.can_trade() or needs_daily_login:
                    log.info("AUTO: not fully authenticated or new day detected, attempting login...")
                    success = True
                    
                    if pool.get_data_client() is None or needs_daily_login:
                        try:
                            res = pool.login_fyers()
                            if isinstance(res, dict) and 'error' in res:
                                log.error("AUTO Fyers login error: %s", res['error'])
                                success = False
                        except Exception as e:
                            log.error("AUTO Fyers login exception: %s", e)
                            success = False
                            
                    if pool.get_execution_client() is None or needs_daily_login:
                        try:
                            res = pool.login_kotak()
                            if isinstance(res, dict) and 'error' in res:
                                log.error("AUTO Kotak login error: %s", res['error'])
                                success = False
                        except Exception as e:
                            log.error("AUTO Kotak login exception: %s", e)
                            success = False
                            
                    if not success:
                        self.consecutive_login_failures += 1
                        log.warning("AUTO login attempt failed. Consecutive failures: %d", self.consecutive_login_failures)
                        
                # Check if we are now fully authenticated
                if pool.can_trade():
                    self.consecutive_login_failures = 0
                    
                    # 2. Once-a-day warehouse refresh AFTER successful login
                    if self.last_auto_login_date != today:
                        log.info("=== AUTO: daily warehouse refresh ===")
                        self.last_auto_login_date = today
                        try:
                            from . import warehouse
                            fy = pool.get_data_client()
                            warehouse.run_daily(fy, keep_days=config.WAREHOUSE_KEEP_DAYS)
                        except Exception as e:
                            log.error("AUTO warehouse refresh failed: %s", e)
                        # Kill the old WebSocket — it's still using yesterday's
                        # token and will be rejected by Fyers. maybe_scan() will
                        # rebuild it with the fresh token on its next cycle.
                        data_client = pool.get_data_client()
                        if data_client and getattr(data_client, '_ws', None) is not None:
                            log.info("AUTO: tearing down stale WS after daily re-login")
                            data_client.stop_ws(keep_symbols=True)
                        self._save_state()

                    if self.state in ('IDLE', 'STOPPED'):
                        log.info("AUTO: fully authenticated, arming bot")
                        self.start()
                    if self.consecutive_login_failures >= 3:
                        log.error("AUTO: 3 consecutive login failures. Backing off for 30 minutes.")
                        self.login_backoff_until = now_ts + 1800  # 30 mins
                        self.consecutive_login_failures = 0
                else:
                    self.consecutive_login_failures = 0
                    log.info("AUTO: login successful!")
                    if self.state in ('IDLE', 'STOPPED'):
                        self.start()

    # ── Control ───────────────────────────────────────────────────────────────
    def start(self):
        if self.state not in ('IDLE', 'STOPPED'):
            log.warning("start() in state %s — ignoring", self.state)
            return
        pool = get_pool()
        data_client = pool.get_data_client()
        if data_client is None:
            log.error("start() — no Fyers data login. Log in to Fyers first.")
            return
        trading = pool.get_trading_accounts()
        if not trading:
            log.error("start() — no execution (Kotak) accounts authenticated. "
                      "Log in to Kotak first.")
            return
        self.state = 'WAITING'
        log.info("LiveTrader started — 1 Fyers data feed, %d trading account(s), "
                 "waiting 09:15", len(trading))
        self._save_state()
        # Live ticks come from the single shared Fyers data feed (account-agnostic).
        data_client.start_ws([config.NIFTY_FYERS_SYM], self.on_tick)

    def stop(self):
        log.info("stop() — force-exiting all positions")
        with self._lock:
            self._force_exit_all('MANUAL_STOP')
            self.state = 'STOPPED'
            self._save_state()
        data_client = get_pool().get_data_client()
        if data_client:
            data_client.stop_ws()

    # ── Scheduled hooks ───────────────────────────────────────────────────────
    def maybe_scan(self):
        if self.state not in ('WAITING', 'TRADING'):
            return
            
        # Ensure websocket is running and tracking our positions
        pool = get_pool()
        data_client = pool.get_data_client()
        if data_client and data_client.is_authenticated():
            if getattr(data_client, '_ws', None) is None:
                syms = [config.NIFTY_FYERS_SYM] + list(self.positions.keys())
                log.info("maybe_scan: WS missing — (re)starting for %d symbols", len(syms))
                data_client.start_ws(syms, self.on_tick)
        if self.breaker_tripped:
            return
        if not _is_trading_day():
            return
        today = datetime.now(IST).date().isoformat()
        if _hhmm() >= config.SCAN_HHMM and self.last_scan_date != today:
            self.force_scan()

    def maybe_force_exit(self):
        if self.state != 'TRADING':
            return
        today = datetime.now(IST).date().isoformat()
        if _hhmm() >= config.FORCE_EXIT_HHMM and self.last_force_exit_date != today:
            log.info("15:25 — force-exiting all positions")
            self._force_exit_all('FORCE_EXIT_1525')
            self.last_force_exit_date = today
            self.state = 'STOPPED'
            # Defer the EOD trade-file write until exits actually fill
            # (fills are detected asynchronously in _check_exit_fills).
            self._eod_write_pending = True
            self._save_state()

    def poll_open_positions(self):
        with self._lock:
            pool = get_pool()
            data_client = pool.get_data_client()
            if data_client and hasattr(data_client, 'force_resubscribe'):
                data_client.force_resubscribe()
            self._check_pending_fills()
            self._check_entry_partial_timeouts()
            self._check_broker_sl_fills()
            self._check_exit_fills()
            self._retry_pending_exits()
            self._check_circuit_breaker()
            self._check_per_stock_caps()
            self._maybe_finalize_eod()
            # Phase 2.1: periodic position reconciliation (every RECON_PERIODIC_SECS)
            if time.time() - self._last_reconcile >= config.RECON_PERIODIC_SECS:
                self._run_reconcile('PERIODIC')
                self._last_reconcile = time.time()

    def _has_active_legs(self) -> bool:
        """True if any leg is still pending entry, open, or closing."""
        return any(
            leg.get('status') in ('PENDING_ENTRY', 'OPEN', 'CLOSING')
            for pos in self.positions.values()
            for leg in pos['legs'].values()
        )

    def _maybe_finalize_eod(self):
        """Write the daily trade file once all exits have filled (or there is
        nothing left to fill). Runs at most once per day."""
        if not self._eod_write_pending:
            return
        if self.pending_entries or self._has_active_legs():
            return  # still waiting on fills
        today = datetime.now(IST).date().isoformat()
        if self.last_trades_written_date == today:
            self._eod_write_pending = False
            return
        self._write_daily_trades()
        self.last_trades_written_date = today
        self._eod_write_pending = False
        self._save_state()

    # ── Reconciliation driver (Phase 2.1) ─────────────────────────────────────
    def _run_reconcile(self, trigger: str):
        """Run a reconcile, update the order gate (recon_state), never raise.

        recon_state flips only on the gating triggers STARTUP/MANUAL; PERIODIC and
        POST_ORDER are monitoring runs that correct + audit but never block trading."""
        report = None
        try:
            report = self.reconciler.reconcile(trigger)
        except Exception as e:
            log.error("reconcile(%s) failed: %s", trigger, e)
        if trigger in ('STARTUP', 'MANUAL'):
            new_state = 'READY' if (report and report.ok) else 'RECON_FAILED'
            if new_state != self.recon_state:
                log.warning("recon_state %s -> %s (trigger=%s)",
                            self.recon_state, new_state, trigger)
            self.recon_state = new_state
            self._save_state()
        return report

    # ── Force scan ────────────────────────────────────────────────────────────
    def force_scan(self):
        today = datetime.now(IST).date().isoformat()
        if self.last_scan_date == today:
            log.warning("force_scan: already scanned today")
            return
        if self.breaker_tripped:
            log.warning("force_scan: circuit breaker tripped")
            return

        pool        = get_pool()
        data_client = pool.get_data_client()
        exec_client = pool.get_execution_client()
        if data_client is None:
            log.error("force_scan: no Fyers data login")
            return
        if exec_client is None:
            log.error("force_scan: no execution (Kotak) authenticated")
            return

        # Phase 2.1: mandatory STARTUP reconcile before the first scan/orders.
        if not self._startup_recon_done:
            self._run_reconcile('STARTUP')
            self._startup_recon_done = True
        if self.recon_state == 'RECON_FAILED':
            log.error("force_scan aborted: recon_state=RECON_FAILED — new orders blocked. "
                      "Run a MANUAL reconcile to recover.")
            self.state = 'WAITING'
            self._save_state()
            return

        log.info("=== LIVE SCAN at %s ===", datetime.now(IST).strftime('%H:%M:%S'))
        self.state          = 'SCANNING'
        self.last_scan_date = today
        self.closed_today.clear()
        self.session_pnl.clear()
        self._save_state()

        try:
            picks = scan_picks()
            log.info("Scan found %d picks", len(picks))
            if picks:
                with self._lock:
                    self._place_entry_orders(picks, exec_client, data_client)
                self.state = 'TRADING'
            else:
                log.info("No picks — staying WAITING")
                self.state = 'WAITING'
        except Exception as e:
            log.exception("force_scan failed: %s", e)
            self.state = 'WAITING'
        self._save_state()

    # ── Entry order fan-out ───────────────────────────────────────────────────
    def _place_entry_orders(self, picks: list, exec_cl, data_client):
        """Place entry limit orders using the single execution client."""
        # Phase 2.1 order gate: never place new entries while reconciliation is failed.
        if self.recon_state == 'RECON_FAILED':
            log.error("_place_entry_orders blocked: recon_state=RECON_FAILED — no entries placed")
            return
        now = datetime.now(IST).isoformat(timespec='seconds')
        
        success_count = 0
        subscribed_symbols = []

        for p in picks:
            if success_count >= config.TOP_N:
                break

            fyer_sym = p['fyers_symbol']
            subscribed_symbols.append(fyer_sym)

            pos = {
                'ns_symbol':    p['ns_symbol'],
                'fyers_symbol': fyer_sym,
                'direction':    p['direction'],
                'gap_pct':      p['gap_pct'],
                'prev_close':   p.get('prev_close'),
                'entry':        p.get('entry'),
                'atr':          p.get('atr'),
                'init_sl':      p.get('init_sl'),
                'trail_sl':     p.get('init_sl'),
                'scale_out_target': p.get('scale_out_target'),
                'watermark':    p.get('entry'),
                'last_price':   p.get('entry'),
                'entry_ref':    p.get('entry'),
                'opened_at':    now,
                'legs':         {},
            }

            username = 'DEFAULT'
            per_tr = config.PER_TRADE_RS
            qty = int(per_tr // p['entry'])
            
            if qty < config.MIN_QTY:
                log.info("Skip %s: qty=%d < MIN_QTY=%d", p['ns_symbol'], qty, config.MIN_QTY)
                continue
                
            side = SIDE_BUY if p['direction'] == 'LONG' else SIDE_SELL
            buffer = p['entry'] * (config.ENTRY_LIMIT_BUFFER_PCT / 100.0)
            limit_price = p['entry'] + buffer if p['direction'] == 'LONG' else p['entry'] - buffer
            limit_price = _round_to_tick(limit_price)

            oid = exec_cl.place_order(
                symbol      = fyer_sym,
                qty         = qty,
                side        = side,
                order_type  = ORDER_TYPE_LIMIT,
                limit_price = limit_price,
                tag         = f'ENT_{os.urandom(6).hex()}',
            ) if exec_cl else None
            
            leg = {
                'username':       username,
                'label':          'ACCOUNT',
                'qty':            qty,
                'per_trade_rs':   per_tr,
                'status':         'PENDING_ENTRY' if oid else 'FAILED',
                'entry_order_id': oid,
                'entry_fill':     None,
                'sl_order_id':    None,
                'exit_order_id':  None,
                'exit_reason':    None,
                'exit_requested': None,
                'exit_attempts':  0,
                'cost_buy':       0.0,
                'unrealized':     0.0,
                'scale_out_done': False,
                # ── Partial-fill tracking (Phase 2.2) ──
                'ordered_qty':        qty,    # what was placed
                'filled_qty':         0,      # cumulative actual fills
                'avg_fill_price':     None,   # broker VWAP across partials
                'partial_fill_count': 0,      # how many partial fills observed
                'first_fill_at':      None,
                'last_fill_at':       None,
                'partial_started_at': None,   # entry-partial timeout anchor (epoch)
            }
            pos['legs'][username] = leg

            if oid:
                success_count += 1
                self.pending_entries[oid] = {
                    'username':     username,
                    'fyers_symbol': fyer_sym,
                    'qty':          qty,
                    'side':         side,
                    'last_limit_price': limit_price,
                    'last_modify_time': time.time(),
                    'created_at':       time.time(),
                }
                log.info("Entry order (LIMIT): %s %s qty=%d limit=%.2f → %s",
                         p['direction'], p['ns_symbol'], qty, limit_price, oid)
            else:
                log.error("Failed to place entry limit order for %s", p['ns_symbol'])

            if any(l.get('entry_order_id') for l in pos['legs'].values()):
                self.positions[fyer_sym] = pos

        if data_client and subscribed_symbols:
            data_client.subscribe_symbols(subscribed_symbols)

        self._save_state()

    # ── Pending fill detection ────────────────────────────────────────────────
    def _check_pending_fills(self):
        if not self.pending_entries:
            return
        pool = get_pool()
        # Collect orderbooks per account (lazy — only if there are pending entries for it)
        needed_usernames = {v['username'] for v in self.pending_entries.values()}
        orderbooks: Dict[str, dict] = {}
        for username in needed_usernames:
            # Poll the EXECUTION client (Kotak or Fyers) for order status
            exec_cl = pool.get_execution_client()
            if exec_cl and (hasattr(exec_cl, 'is_authenticated') and exec_cl.is_authenticated()):
                orders = exec_cl.get_orderbook()
                orderbooks[username] = {str(o.get('id', '')): o for o in orders}

        filled = []
        for oid, ref in list(self.pending_entries.items()):
            username   = ref['username']
            fyers_sym  = ref['fyers_symbol']
            ob         = orderbooks.get(username, {})
            o          = ob.get(str(oid))
            if not o:
                continue
            status     = o.get('status', 0)
            filled_qty = int(o.get('filled_qty', 0))
            
            if status == 2:   # FULLY TRADED
                fill_price = float(o.get('tradedPrice', 0))
                if not fill_price:
                    fill_price = (self.positions.get(fyers_sym, {})
                                  .get('entry') or 0)
                log.info("[%s] Entry FILLED: %s @ %.2f qty=%d (order %s)",
                         username, fyers_sym, fill_price, filled_qty or ref.get('qty', 0), oid)
                filled.append((oid, username, fyers_sym, fill_price, filled_qty or ref.get('qty', 0)))
            elif status in (1, 5):   # CANCELLED / REJECTED
                if filled_qty > 0:
                    # Partial fill — some shares executed before cancellation
                    fill_price = float(o.get('tradedPrice', 0))
                    if not fill_price:
                        fill_price = (self.positions.get(fyers_sym, {})
                                      .get('entry') or 0)
                    log.warning("[%s] Entry order %s %s PARTIAL FILL: %d of %d shares filled @ %.2f",
                                username, oid, fyers_sym, filled_qty, ref.get('qty', 0), fill_price)
                    filled.append((oid, username, fyers_sym, fill_price, filled_qty))
                else:
                    rej_rsn = o.get('_raw', {}).get('rejRsn', o.get('_raw', {}).get('rjctRsn', 'Unknown Reason'))
                    log.error("[%s] Entry order %s %s CANCELLED/REJECTED. Reason: %s",
                              username, oid, fyers_sym, rej_rsn)
                    filled.append((oid, username, fyers_sym, None, 0))
            elif status == 6:  # OPEN/PENDING
                ordered = int(ref.get('qty', 0))
                # Partial fill while the order is still working → PARTIAL_FILL.
                # Don't chase a partially-filled order; the timeout sweep resolves it.
                if 0 < filled_qty < ordered:
                    pos = self.positions.get(fyers_sym, {})
                    leg = pos.get('legs', {}).get(username)
                    if leg is not None:
                        fp = float(o.get('tradedPrice', 0)) or leg.get('avg_fill_price') or pos.get('entry', 0)
                        self._apply_fill_progress(leg, ordered, filled_qty, fp, completing=False)
                        if leg.get('status') != 'PARTIAL_FILL':
                            leg['status'] = 'PARTIAL_FILL'
                            leg['partial_started_at'] = time.time()
                            log.warning("[%s] Entry PARTIAL_FILL: %s %d of %d @ %.2f (order %s)",
                                        username, fyers_sym, filled_qty, ordered, fp, oid)
                        self._save_state()
                    continue
                # 5-second LTP chaser
                now_ts = time.time()
                created_at = ref.get('created_at', ref.get('last_modify_time', now_ts))
                age = now_ts - created_at
                    
                if now_ts - ref.get('last_modify_time', 0) >= 5:
                    pos = self.positions.get(fyers_sym, {})
                    ltp = pos.get('last_price')
                    if ltp and ltp > 0:
                        new_limit = _round_to_tick(ltp)
                        if new_limit != ref.get('last_limit_price'):
                            exec_cl = pool.get_execution_client()
                            if exec_cl and hasattr(exec_cl, 'modify_order'):
                                last_lim = ref.get('last_limit_price', 0)
                                log.info("[%s] Chasing entry %s limit %.2f -> %.2f (LTP)",
                                         username, fyers_sym, last_lim, new_limit)
                                
                                qty = ref.get('qty') or pos.get('legs', {}).get(username, {}).get('qty', 0)
                                side = ref.get('side') or (SIDE_BUY if pos.get('direction') == 'LONG' else SIDE_SELL)

                                ok = exec_cl.modify_order(
                                    order_id=oid,
                                    symbol=fyers_sym,
                                    qty=qty,
                                    side=side,
                                    order_type=ORDER_TYPE_LIMIT,
                                    limit_price=new_limit
                                )
                                if ok:
                                    ref['last_limit_price'] = new_limit
                                    ref['last_modify_time'] = now_ts
                                else:
                                    # Update time so it doesn't spam on failure
                                    ref['last_modify_time'] = now_ts

        for oid, username, fyers_sym, fill_price, actual_qty in filled:
            del self.pending_entries[oid]
            pos = self.positions.get(fyers_sym)
            if not pos:
                continue
            leg = pos['legs'].get(username)
            if not leg:
                continue
            if fill_price is None:
                leg['status'] = 'FAILED'
                continue

            qty = actual_qty if actual_qty > 0 else int(leg.get('qty', 0))
            ordered = int(leg.get('ordered_qty') or qty)
            # Record cumulative fill progress (counts the completing fill only if
            # the leg had already been seen partial). Then open the leg.
            self._apply_fill_progress(leg, ordered, qty, fill_price, completing=True)
            self._finalize_open_leg(fyers_sym, username, fill_price, qty)

        self._save_state()
        # Phase 2.1: after fills confirm, verify they landed on the broker side.
        if filled:
            self._run_reconcile('POST_ORDER')

    # ── Partial-fill helpers (Phase 2.2) ──────────────────────────────────────
    def _apply_fill_progress(self, leg: dict, ordered: int, filled: int,
                             avg_price, completing: bool):
        """Update cumulative fill fields on a leg. partial_fill_count counts each
        observed partial increase; the COMPLETING fill increments it only if the
        leg was already partial (so a clean immediate full fill stays count=0)."""
        now = datetime.now(IST).isoformat(timespec='seconds')
        if leg.get('ordered_qty') is None:
            leg['ordered_qty'] = ordered
        prev = int(leg.get('filled_qty', 0) or 0)
        increased = filled > prev
        leg['filled_qty'] = filled
        if avg_price:
            leg['avg_fill_price'] = round(float(avg_price), 2)
        if increased:
            leg['last_fill_at'] = now
            if not leg.get('first_fill_at'):
                leg['first_fill_at'] = now
            was_partial = (leg.get('status') == 'PARTIAL_FILL'
                           or int(leg.get('partial_fill_count', 0) or 0) > 0)
            if (not completing) or was_partial:
                leg['partial_fill_count'] = int(leg.get('partial_fill_count', 0) or 0) + 1

    def _finalize_open_leg(self, fyers_sym: str, leg_key: str, fill_price: float, qty: int):
        """Move a filled entry leg to OPEN: set entry fields + recompute init_sl.
        Shared by the full-fill path and the partial-timeout path."""
        pos = self.positions.get(fyers_sym)
        if not pos:
            return
        leg = pos['legs'].get(leg_key)
        if not leg:
            return
        leg['qty'] = qty
        atr = pos['atr']
        if pos['direction'] == 'LONG':
            init_sl = round(fill_price - config.INIT_ATR_MULT * atr, 2)
        else:
            init_sl = round(fill_price + config.INIT_ATR_MULT * atr, 2)
        leg['entry_fill'] = round(fill_price, 2)
        leg['cost_buy']   = _calc_costs(
            'BUY' if pos['direction'] == 'LONG' else 'SELL', fill_price, qty)
        leg['status']     = 'OPEN'
        if not pos.get('_sl_adjusted_for_fill'):
            pos['init_sl']  = init_sl
            pos['trail_sl'] = init_sl
            pos['watermark'] = fill_price
            pos['_sl_adjusted_for_fill'] = True
        pos['entry_ref'] = fill_price
        log.info("[%s] Position OPEN: %s %s entry=%.2f init_sl=%.2f qty=%d",
                 leg.get('username', leg_key), pos['ns_symbol'], pos['direction'],
                 fill_price, init_sl, qty)
        self._save_state()

    def _check_entry_partial_timeouts(self):
        """Sweep PARTIAL_FILL entry legs: once a leg has been partially filled for
        longer than PARTIAL_FILL_TIMEOUT_SECS with no completion, cancel the pending
        qty and accept the partial as the position (ordered_qty := filled_qty, OPEN).
        SL/exit logic then runs on the smaller qty."""
        now = time.time()
        exec_cl = get_pool().get_execution_client()
        for fyers_sym, pos in list(self.positions.items()):
            for leg_key, leg in list(pos.get('legs', {}).items()):
                if leg.get('status') != 'PARTIAL_FILL':
                    continue
                started = leg.get('partial_started_at') or now
                if now - started < config.PARTIAL_FILL_TIMEOUT_SECS:
                    continue
                oid = leg.get('entry_order_id')
                filled = int(leg.get('filled_qty', 0) or 0)
                ordered = int(leg.get('ordered_qty') or leg.get('qty', 0))
                username = leg.get('username', leg_key)
                if oid and exec_cl:
                    try:
                        exec_cl.cancel_order(oid)
                    except Exception as e:  # noqa: BLE001
                        log.warning("[%s] partial-timeout cancel %s failed: %s", username, oid, e)
                self.pending_entries.pop(str(oid), None)
                fill_price = leg.get('avg_fill_price') or pos.get('entry', 0)
                log.warning("[%s] Entry PARTIAL_FILL timeout: accepting %d of %d for %s; "
                            "cancelled remainder", username, filled, ordered, fyers_sym)
                leg['ordered_qty'] = filled
                if filled > 0:
                    self._finalize_open_leg(fyers_sym, leg_key, fill_price, filled)
                else:
                    leg['status'] = 'FAILED'
                    self._save_state()

    def _handle_critical_partial(self, fyers_sym: str, leg_key: str, leg: dict,
                                 reason: str, resting_order_id, already_filled: int,
                                 fill_price: float):
        """SL/exit partial fill → cancel any resting remainder, then IOC-MARKET the
        pending qty. Retry up to PARTIAL_FILL_CRITICAL_MAX_RETRIES; if a residual
        still remains, record what exited and leave the rest as PARTIAL_FILL_EXIT
        with a CRITICAL alert for manual handling. Never loops indefinitely."""
        pos = self.positions.get(fyers_sym)
        if not pos:
            return
        exec_cl = get_pool().get_execution_client()
        username = leg.get('username', leg_key)
        ordered = int(leg.get('qty', 0))
        exit_side = SIDE_SELL if pos['direction'] == 'LONG' else SIDE_BUY

        # 1. cancel the resting remainder of the SL/exit order (if still live)
        if resting_order_id and exec_cl:
            try:
                exec_cl.cancel_order(resting_order_id)
            except Exception as e:  # noqa: BLE001
                log.warning("[%s] %s partial: cancel %s failed: %s", username, reason, resting_order_id, e)
        leg['sl_order_id'] = None
        leg['exit_order_id'] = None

        # 2. IOC-market the remainder, retry-once, never loop
        fills = []
        if already_filled > 0 and fill_price:
            fills.append((already_filled, float(fill_price)))
        pending = ordered - already_filled
        attempts = 0
        while pending > 0 and attempts <= config.PARTIAL_FILL_CRITICAL_MAX_RETRIES:
            attempts += 1
            ioc_oid = (exec_cl.place_order(fyers_sym, pending, exit_side, ORDER_TYPE_MARKET,
                                           tag=f'{reason}_IOC', validity='IOC')
                       if exec_cl else None)
            st = exec_cl.get_order_status(ioc_oid) if (exec_cl and ioc_oid) else None
            f = int(st.get('filled_qty', 0)) if st else 0
            p = float(st.get('tradedPrice', 0)) if st else 0.0
            if f > 0:
                fills.append((f, p))
                pending -= f
            log.warning("[%s] %s partial IOC attempt %d: requested %d, filled %d, pending %d",
                        username, reason, attempts, pending + f, f, pending)

        exited = ordered - pending
        tq = sum(q for q, _ in fills)
        exit_price = (sum(q * pr for q, pr in fills) / tq) if tq else (
            pos.get('last_price') or pos.get('entry') or 0.0)

        if pending <= 0:
            # fully exited (SL/exit partial + IOC remainder)
            self._record_close_leg(fyers_sym, leg_key, exit_price, reason=f'{reason}_PARTIAL_IOC')
        else:
            if exited > 0:
                self._record_close_leg(fyers_sym, leg_key, exit_price,
                                       reason=f'{reason}_PARTIAL_IOC', partial_qty=exited)
            leg['status'] = 'PARTIAL_FILL_EXIT'
            leg['exit_reason'] = f'{reason}_RESIDUAL_UNRESOLVED'
            log.critical("[%s] PARTIAL FILL UNRESOLVED (%s): %s ordered=%d filled=%d residual=%d "
                         "after %d IOC attempts — MANUAL ACTION REQUIRED. leg=%s exit_order_id=%s",
                         username, reason, pos.get('ns_symbol'), ordered, exited, pending,
                         attempts, leg['status'], leg.get('exit_order_id'))
        self._save_state()

    # ── Broker-side protective stop ───────────────────────────────────────────
    def _place_broker_sl(self, fyers_sym: str, leg_key: str, trigger: float):
        """Place an SL-M order on the execution broker as a hard backstop."""
        pos = self.positions.get(fyers_sym)
        if not pos:
            return
        leg = pos['legs'].get(leg_key)
        if not leg or leg.get('status') != 'OPEN':
            return
        real_username = leg.get('username', leg_key)
        exec_cl = get_pool().get_execution_client()
        if not exec_cl or not exec_cl.is_authenticated():
            log.warning("[%s] Cannot place broker SL for %s — exec not authenticated",
                        real_username, pos['ns_symbol'])
            return
        # Protective side is opposite the position: LONG → SELL stop, SHORT → BUY stop
        sl_side = SIDE_SELL if pos['direction'] == 'LONG' else SIDE_BUY
        sl_oid  = exec_cl.place_order(
            symbol     = fyers_sym,
            qty        = leg['qty'],
            side       = sl_side,
            order_type = ORDER_TYPE_SL_M,
            stop_price = _round_to_tick(trigger),
            tag        = f'SL_{os.urandom(6).hex()}',
        )
        if sl_oid:
            leg['sl_order_id'] = sl_oid
            log.info("[%s] Broker SL placed: %s trigger=%.2f qty=%d → %s",
                     real_username, pos['ns_symbol'], trigger, leg['qty'], sl_oid)
        else:
            log.error("[%s] Broker SL placement FAILED for %s (trigger=%.2f) — "
                      "position relies on software SL only", real_username,
                      pos['ns_symbol'], trigger)

    def _cancel_broker_sl(self, leg: dict, leg_key: str):
        """Cancel a leg's resting broker SL (before a software-driven exit)."""
        sl_oid = leg.get('sl_order_id')
        if not sl_oid:
            return
        real_username = leg.get('username', leg_key)
        exec_cl = get_pool().get_execution_client()
        if exec_cl and exec_cl.is_authenticated():
            try:
                exec_cl.cancel_order(sl_oid)
            except Exception as e:
                log.warning("[%s] cancel broker SL %s failed: %s", real_username, sl_oid, e)
        leg['sl_order_id'] = None

    # ── Tick processing (WS) ─────────────────────────────────────────────────
    def on_tick(self, msg):
        if isinstance(msg, dict):
            msg = [msg]
        elif not isinstance(msg, list):
            return
        exits_needed = []
        scale_outs_needed = []
        for tick in msg:
            sym = tick.get('symbol') or tick.get('n')
            ltp = tick.get('ltp')   or tick.get('v', {}).get('lp')
            if not sym or ltp is None:
                continue
            ltp = float(ltp)
            with self._lock:
                pos = self.positions.get(sym)
                if not pos:
                    continue
                # Check at least one leg is OPEN
                open_legs = [u for u, l in pos['legs'].items()
                             if l.get('status') == 'OPEN']
                if not open_legs:
                    continue
                if _tick_is_bad(pos, ltp):
                    continue

                pos['last_price'] = ltp
                # Update per-leg unrealized
                for u in open_legs:
                    leg = pos['legs'][u]
                    ef  = leg.get('entry_fill')
                    if ef:
                        leg['unrealized'] = _gross_pnl(
                            pos['direction'], ef, ltp, leg['qty'])

                result = update_trail(pos, ltp)
                
                scale_out = False
                if pos.get('scale_out_target'):
                    if pos['direction'] == 'LONG' and ltp >= pos['scale_out_target']:
                        scale_out = True
                    elif pos['direction'] == 'SHORT' and ltp <= pos['scale_out_target']:
                        scale_out = True
                        
                if result == 'EXIT':
                    exits_needed.append(sym)
                elif scale_out:
                    scale_outs_needed.append(sym)

        for sym in exits_needed:
            with self._lock:
                pos = self.positions.get(sym)
                if pos:
                    open_legs = [u for u, l in pos['legs'].items()
                                 if l.get('status') == 'OPEN']
                    if open_legs:
                        log.info("Trail SL crossed: %s ltp=%.2f sl=%.2f → exit all legs",
                                 pos['ns_symbol'], pos['last_price'], pos['trail_sl'])
                        self._place_exit_orders(sym, reason='SL_HIT')

        for sym in scale_outs_needed:
            with self._lock:
                pos = self.positions.get(sym)
                if pos:
                    for leg_key, leg in list(pos['legs'].items()):
                        if leg.get('status') == 'OPEN' and not leg.get('scale_out_done'):
                            self._execute_scale_out(sym, leg_key)

        if self.broadcast:
            try:
                self.broadcast(self.status())
            except Exception:
                pass

    def _execute_scale_out(self, fyers_sym: str, leg_key: str):
        pos = self.positions.get(fyers_sym)
        leg = pos['legs'].get(leg_key)
        if not leg or leg.get('status') != 'OPEN' or leg.get('scale_out_done'):
            return
            
        sell_qty = int(leg['qty'] * config.SCALE_OUT_PCT)
        if sell_qty <= 0:
            leg['scale_out_done'] = True
            return
            
        new_leg_id = f"{leg_key}_rem"
        rem_qty = leg['qty'] - sell_qty
        
        new_leg = dict(leg)
        new_leg['qty'] = rem_qty
        new_leg['scale_out_done'] = True
        new_leg['sl_order_id'] = None
        
        leg['qty'] = sell_qty
        leg['scale_out_done'] = True
        
        pos['legs'][new_leg_id] = new_leg
        
        pos['trail_sl'] = pos['entry']
        
        
        log.info("[%s] Scaling out 50%% of %s, trail SL moved to Break-Even (%.2f)",
                 leg.get('username', leg_key), pos['ns_symbol'], pos['trail_sl'])
        
        leg['exit_requested'] = 'SCALE_OUT'
        success = self._try_exit_leg(fyers_sym, leg_key)
        
        if not success:
            # Revert the leg split if broker rejected the exit order
            leg['qty'] = leg['qty'] + rem_qty
            leg['scale_out_done'] = False
            leg['exit_requested'] = None
            pos['trail_sl'] = pos['init_sl'] # Revert trail SL
            del pos['legs'][new_leg_id]
            log.warning("[%s] Scale out order failed. Reverted internal leg split for %s", 
                        leg.get('username', leg_key), pos['ns_symbol'])
        
        # self._place_broker_sl(fyers_sym, new_leg_id, pos['entry'])
        self._save_state()

    # ── Exit order fan-out ────────────────────────────────────────────────────
    def _place_exit_orders(self, fyers_sym: str, reason: str):
        """Request a software exit on all OPEN legs of this symbol. Marks each
        leg as 'exit_requested' so a failed placement is retried by the poll
        loop (_retry_pending_exits)."""
        pos = self.positions.get(fyers_sym)
        if not pos:
            return
        for leg_key, leg in pos['legs'].items():
            if leg.get('status') != 'OPEN':
                continue
            leg['exit_requested'] = reason
            self._try_exit_leg(fyers_sym, leg_key)
        self._save_state()

    def _try_exit_leg(self, fyers_sym: str, leg_key: str) -> bool:
        """Place a market exit for one OPEN leg (cancelling its resting broker SL
        first). Returns True if the exit order was accepted."""
        pos = self.positions.get(fyers_sym)
        if not pos:
            return False
        leg = pos['legs'].get(leg_key)
        if not leg or leg.get('status') != 'OPEN':
            return False
        reason  = leg.get('exit_requested') or 'EXIT'
        real_username = leg.get('username', leg_key)
        exec_cl = get_pool().get_execution_client()
        if not exec_cl or not exec_cl.is_authenticated():
            log.warning("[%s] Cannot exit %s — execution client not authenticated",
                        real_username, pos['ns_symbol'])
            return False

        # Cancel the resting broker SL so it can't double-fill against our exit.
        self._cancel_broker_sl(leg, leg_key)

        leg['exit_attempts'] = leg.get('exit_attempts', 0) + 1
        exit_side = SIDE_SELL if pos['direction'] == 'LONG' else SIDE_BUY
        
        # Place at exact LTP for the 10-second exit chaser
        ltp = pos.get('last_price', pos.get('entry', 0))
        limit_price = _round_to_tick(ltp)

        oid = exec_cl.place_order(
            symbol     = fyers_sym,
            qty        = leg['qty'],
            side       = exit_side,
            order_type = ORDER_TYPE_LIMIT,
            limit_price= limit_price,
            tag        = f'EXT_{os.urandom(6).hex()}',
        )
        if oid:
            leg['status']        = 'CLOSING'
            leg['exit_order_id'] = oid
            leg['exit_reason']   = reason
            leg['exit_requested'] = None
            leg['exit_last_modify_time'] = time.time()
            leg['exit_last_limit_price'] = limit_price
            log.info("[%s] Exit order: %s qty=%d reason=%s → %s",
                     real_username, pos['ns_symbol'], leg['qty'], reason, oid)
            return True
        log.error("[%s] Exit placement FAILED for %s (attempt %d) — will retry",
                  real_username, pos['ns_symbol'], leg['exit_attempts'])
        return False

    def _retry_pending_exits(self):
        """Re-attempt exits for legs whose previous placement failed."""
        for sym in list(self.positions.keys()):
            pos = self.positions.get(sym)
            if not pos:
                continue
            for leg_key, leg in pos['legs'].items():
                if leg.get('status') == 'OPEN' and leg.get('exit_requested'):
                    if leg.get('exit_attempts', 0) >= config.MAX_EXIT_RETRIES:
                        real_username = leg.get('username', leg_key)
                        log.error("[%s] Exit for %s exhausted %d retries — broker SL "
                                  "is the remaining backstop", real_username,
                                  pos['ns_symbol'], config.MAX_EXIT_RETRIES)
                        continue
                    self._try_exit_leg(sym, leg_key)

    # ── Broker-SL fill detection ──────────────────────────────────────────────
    def _check_broker_sl_fills(self):
        """Detect when a resting broker SL has triggered/filled on an OPEN leg
        (i.e. the hard backstop fired before any software exit)."""
        pool = get_pool()
        needed: Dict[str, list] = {}   # username → [(sym, leg_key, leg)]
        for sym, pos in self.positions.items():
            for leg_key, leg in pos['legs'].items():
                if leg.get('status') == 'OPEN' and leg.get('sl_order_id'):
                    u = leg.get('username', leg_key)
                    needed.setdefault(u, []).append((sym, leg_key, leg))
        if not needed:
            return
        orderbooks: Dict[str, dict] = {}
        for username in needed:
            exec_cl = pool.get_execution_client()
            if exec_cl and exec_cl.is_authenticated():
                orders = exec_cl.get_orderbook()
                orderbooks[username] = {str(o.get('id', '')): o for o in orders}
        for username, sym_legs in needed.items():
            ob = orderbooks.get(username, {})
            for sym, leg_key, leg in sym_legs:
                o = ob.get(str(leg.get('sl_order_id', '')))
                if not o:
                    continue
                status     = o.get('status', 0)
                filled_qty = int(o.get('filled_qty', 0))
                ordered    = int(leg.get('qty', 0))
                pos        = self.positions.get(sym)
                sl_price   = float(o.get('tradedPrice', 0)
                                   or pos.get('trail_sl')
                                   or pos.get('last_price', 0))
                if status == 2:   # broker SL FULLY filled
                    log.warning("[%s] BROKER SL fired: %s @ %.2f", username,
                                pos['ns_symbol'], sl_price)
                    leg['sl_order_id'] = None
                    self._record_close_leg(sym, leg_key, sl_price, reason='BROKER_SL')
                elif 0 < filled_qty < ordered:   # PARTIAL SL → escalate (unbounded risk)
                    log.warning("[%s] BROKER SL PARTIAL: %s %d of %d @ %.2f — escalating to IOC",
                                username, pos['ns_symbol'], filled_qty, ordered, sl_price)
                    self._handle_critical_partial(
                        sym, leg_key, leg, 'SL',
                        resting_order_id=leg.get('sl_order_id'),
                        already_filled=filled_qty, fill_price=sl_price)

    # ── Exit fill detection ───────────────────────────────────────────────────
    def _check_exit_fills(self):
        """Detect filled exit orders and record closes."""
        pool = get_pool()
        # Collect which accounts have CLOSING legs
        needed: Dict[str, list] = {}  # username → [(sym, leg_key, leg)]
        for sym, pos in self.positions.items():
            for leg_key, leg in pos['legs'].items():
                if leg.get('status') == 'CLOSING' and leg.get('exit_order_id'):
                    u = leg.get('username', leg_key)
                    needed.setdefault(u, []).append((sym, leg_key, leg))

        if not needed:
            return

        orderbooks: Dict[str, dict] = {}
        for username in needed:
            exec_cl = pool.get_execution_client()
            if exec_cl and exec_cl.is_authenticated():
                orders = exec_cl.get_orderbook()
                orderbooks[username] = {str(o.get('id', '')): o for o in orders}

        for username, sym_legs in needed.items():
            ob = orderbooks.get(username, {})
            for sym, leg_key, leg in sym_legs:
                oid = str(leg.get('exit_order_id', ''))
                o   = ob.get(oid)
                if not o:
                    continue
                status = o.get('status', 0)
                filled_qty = int(o.get('filled_qty', 0))   # normalised key (was 'fldQty' — never populated)
                ordered = int(leg.get('qty', 0))

                if status == 2:   # FILLED
                    pos        = self.positions.get(sym)
                    exit_price = float(o.get('tradedPrice', 0)
                                       or pos.get('last_price', pos.get('entry', 0)))
                    log.info("[%s] Exit FILLED: %s @ %.2f (order %s)",
                             username, pos['ns_symbol'], exit_price, oid)
                    self._record_close_leg(sym, leg_key, exit_price,
                                           reason=leg.get('exit_reason', 'UNKNOWN'))
                elif 0 < filled_qty < ordered:
                    # PARTIAL exit — whether still working (6) or cancelled with a
                    # partial (5): leaving qty open at broker is unbounded risk →
                    # cancel any resting remainder and IOC-market the rest.
                    pos = self.positions.get(sym)
                    px  = float(o.get('tradedPrice', 0)
                                or pos.get('last_price', pos.get('entry', 0)))
                    log.warning("[%s] Exit PARTIAL: %s %d of %d @ %.2f — escalating to IOC",
                                username, pos['ns_symbol'], filled_qty, ordered, px)
                    self._handle_critical_partial(
                        sym, leg_key, leg, 'EXIT',
                        resting_order_id=(oid if status == 6 else None),
                        already_filled=filled_qty, fill_price=px)
                elif status in (1, 5):
                    log.error("[%s] Exit order %s CANCELLED/REJECTED — resetting to OPEN",
                              username, oid)
                    leg['exit_order_id'] = None
                    if leg.get('status') != 'CLOSED':
                        leg['status'] = 'OPEN'
                elif status == 6:  # OPEN/PENDING
                    now_ts = time.time()
                    if now_ts - leg.get('exit_last_modify_time', 0) >= 10:
                        pos = self.positions.get(sym, {})
                        ltp = pos.get('last_price')
                        if ltp and ltp > 0:
                            new_limit = _round_to_tick(ltp)
                            if new_limit != leg.get('exit_last_limit_price'):
                                exec_cl = pool.get_execution_client()
                                if exec_cl and hasattr(exec_cl, 'modify_order'):
                                    log.info("[%s] Chasing exit %s limit %.2f -> %.2f (LTP)",
                                             username, pos['ns_symbol'], leg.get('exit_last_limit_price', 0), new_limit)
                                    exit_side = SIDE_SELL if pos['direction'] == 'LONG' else SIDE_BUY
                                    ok = exec_cl.modify_order(
                                        order_id=oid,
                                        symbol=sym,
                                        qty=leg['qty'],
                                        side=exit_side,
                                        order_type=ORDER_TYPE_LIMIT,
                                        limit_price=new_limit
                                    )
                                    if ok:
                                        leg['exit_last_limit_price'] = new_limit
                                        leg['exit_last_modify_time'] = now_ts
                                    else:
                                        leg['exit_last_modify_time'] = now_ts

    # ── Record close for one leg ──────────────────────────────────────────────
    def _record_close_leg(self, fyers_sym: str, leg_key: str,
                          exit_price: float, reason: str, partial_qty: int = 0):
        pos = self.positions.get(fyers_sym)
        if not pos:
            return
        leg = pos['legs'].get(leg_key)
        if not leg:
            return
            
        real_username = leg.get('username', leg_key)

        entry      = leg.get('entry_fill') or pos.get('entry', 0)
        close_qty  = partial_qty if partial_qty > 0 else leg['qty']
        
        if leg['qty'] > 0:
            cost_buy_portion = (leg.get('cost_buy', 0) / leg['qty']) * close_qty
        else:
            cost_buy_portion = leg.get('cost_buy', 0)
            
        cost_sell  = _calc_costs('SELL' if pos['direction'] == 'LONG' else 'BUY',
                                  exit_price, close_qty)
        gross      = _gross_pnl(pos['direction'], entry, exit_price, close_qty)
        total_cost = round(cost_buy_portion + cost_sell, 2)
        net        = round(gross - total_cost, 2)

        closed_rec = {
            'ns_symbol':   pos['ns_symbol'],
            'fyers_symbol':fyers_sym,
            'direction':   pos['direction'],
            'qty':         close_qty,
            'entry_fill':  entry,
            'exit_fill':   round(exit_price, 2),
            'init_sl':     pos['init_sl'],
            'final_sl':    pos['trail_sl'],
            'atr':         pos['atr'],
            'gap_pct':     pos['gap_pct'],
            'gross_pnl':   gross,
            'total_cost':  total_cost,
            'net_pnl':     net,
            'exit_reason': reason,
            'opened_at':   pos.get('opened_at'),
            'closed_at':   datetime.now(IST).isoformat(timespec='seconds'),
        }
        self.closed_today.setdefault(real_username, []).append(closed_rec)
        self.session_pnl[real_username] = round(
            self.session_pnl.get(real_username, 0.0) + net, 2)

        log.info("[%s] CLOSED %s %s qty=%d entry=%.2f exit=%.2f net=₹%s reason=%s",
                 real_username, pos['ns_symbol'], pos['direction'], close_qty,
                 entry, exit_price, f"{net:+,.0f}", reason)

        if partial_qty > 0 and partial_qty < leg['qty']:
            leg['qty'] -= partial_qty
            leg['cost_buy'] -= cost_buy_portion
        else:
            # Cancel any still-resting broker SL for this leg (e.g. a normal exit
            # filled while the protective stop was still live).
            self._cancel_broker_sl(leg, leg_key)
            leg['status']     = 'CLOSED'
            leg['unrealized'] = 0.0

        # Remove position if ALL legs are done
        all_done = all(l.get('status') in ('CLOSED', 'FAILED')
                       for l in pos['legs'].values())
        if all_done:
            del self.positions[fyers_sym]

        self._save_state()

    # ── Force exit ────────────────────────────────────────────────────────────
    def _force_exit_position(self, fyers_sym: str, reason: str):
        pos = self.positions.get(fyers_sym)
        if not pos:
            return
        self._place_exit_orders(fyers_sym, reason=reason)

    def _force_exit_all(self, reason: str):
        log.warning("force_exit_all: reason=%s, %d symbols", reason, len(self.positions))
        for sym in list(self.positions.keys()):
            try:
                self._force_exit_position(sym, reason)
            except Exception as e:
                log.exception("force_exit %s failed: %s", sym, e)
        self.pending_entries.clear()
        self._save_state()

    # ── Risk checks ───────────────────────────────────────────────────────────
    def _check_circuit_breaker(self):
        if self.breaker_tripped:
            return
        # Aggregate across all accounts
        total_pnl = (sum(self.session_pnl.values())
                     + sum(
                         leg.get('unrealized', 0)
                         for pos in self.positions.values()
                         for leg in pos['legs'].values()
                         if leg.get('status') == 'OPEN'
                     ))
        if total_pnl < config.CIRCUIT_BREAKER_RS:
            log.error("CIRCUIT BREAKER — total=₹%s threshold=₹%s",
                      f"{total_pnl:+,.0f}", f"{config.CIRCUIT_BREAKER_RS:+,.0f}")
            self._force_exit_all('CIRCUIT_BREAKER')
            self.breaker_tripped    = True
            self.breaker_tripped_at = datetime.now(IST).isoformat(timespec='seconds')
            self.state = 'STOPPED'
            self._save_state()

    def _check_per_stock_caps(self):
        for sym in list(self.positions.keys()):
            pos = self.positions.get(sym)
            if not pos:
                continue
            for leg_key, leg in list(pos['legs'].items()):
                if (leg.get('status') == 'OPEN'
                        and leg.get('unrealized', 0) < config.MAX_LOSS_PER_STOCK_RS):
                    u = leg.get('username', leg_key)
                    log.warning("[%s] Per-stock cap: %s unrealized=₹%s",
                                u, pos['ns_symbol'], f"{leg['unrealized']:+,.0f}")
                    # Exit only this account's leg (cancels broker SL + retries).
                    leg['exit_requested'] = 'MAX_LOSS_CAP'
                    self._try_exit_leg(sym, leg_key)
                    self._save_state()

    # ── EOD trade file ────────────────────────────────────────────────────────
    def _write_daily_trades(self):
        today = datetime.now(IST).date().isoformat()
        path  = config.TRADES_DIR / f"live_trades_{today}.json"
        try:
            path.write_text(
                json.dumps(self.closed_today, indent=2, default=str), encoding='utf-8')
            total = sum(len(v) for v in self.closed_today.values())
            log.info("Wrote %d trades to %s", total, path)
        except Exception as e:
            log.warning("Could not write daily trades: %s", e)

    # ── Status payload ────────────────────────────────────────────────────────
    def status(self) -> dict:
        pool      = get_pool()
        
        am = {
            'username': 'DEFAULT',
            'label': 'ACCOUNT',
            'authenticated': pool.get_data_client() is not None,
            'kotak_authenticated': pool.get_execution_client() is not None,
            'margin_per_stock': config.MARGIN_PER_STOCK,
            'leverage': config.LEVERAGE,
        }

        # Per-account status (just one)
        accounts_status = []
        agg_session = 0.0
        agg_unreal  = 0.0

        # Snapshot under the lock so we never iterate self.positions while
        # another thread is adding/removing a symbol.
        with self._lock:
            u         = 'DEFAULT'
            s_pnl     = self.session_pnl.get(u, 0.0)
            closed    = self.closed_today.get(u, [])
            open_pos  = []
            unreal    = 0.0
            for sym, pos in self.positions.items():
                leg = pos['legs'].get(u)
                if not leg or leg.get('status') in ('CLOSED', 'FAILED'):
                    continue
                unreal += leg.get('unrealized', 0)
                open_pos.append({
                    'ns_symbol':   pos['ns_symbol'],
                    'fyers_symbol':sym,
                    'direction':   pos['direction'],
                    'qty':         leg['qty'],
                    'status':      leg['status'],
                    'entry_fill':  leg.get('entry_fill'),
                    'last_price':  pos.get('last_price'),
                    'init_sl':     pos.get('init_sl'),
                    'trail_sl':    pos.get('trail_sl'),
                    'atr':         pos.get('atr'),
                    'gap_pct':     pos.get('gap_pct'),
                    'unrealized':  leg.get('unrealized', 0),
                    'opened_at':   pos.get('opened_at'),
                })
            agg_session += s_pnl
            agg_unreal  += unreal
            accounts_status.append({
                **am,
                'session_pnl':     round(s_pnl, 2),
                'open_unrealized': round(unreal, 2),
                'total_pnl':       round(s_pnl + unreal, 2),
                'open_positions':  open_pos,
                'closed_today':    closed,
                'n_open':          len(open_pos),
                'n_closed':        len(closed),
            })

        return {
            'state':               self.state,
            'positions':           self.positions,
            'accounts':            accounts_status,
            'pending_entries':     len(self.pending_entries),
            'aggregate': {
                'session_pnl':     round(agg_session, 2),
                'open_unrealized': round(agg_unreal, 2),
                'total_pnl':       round(agg_session + agg_unreal, 2),
            },
            'last_scan_date':      self.last_scan_date,
            'breaker_tripped':     self.breaker_tripped,
            'breaker_tripped_at':  self.breaker_tripped_at,
            'auto_mode':           self.auto_mode,
            'last_auto_login_date': self.last_auto_login_date,
        }


# ── Singleton ─────────────────────────────────────────────────────────────────
_trader: Optional[LiveTrader] = None

def get_trader() -> LiveTrader:
    global _trader
    if _trader is None:
        _trader = LiveTrader()
    return _trader

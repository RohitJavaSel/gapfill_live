"""
Live trader configuration — mirrors E4_ATR_TRAIL paper-trade params exactly.
The only differences are the order-execution and path settings.
"""
from __future__ import annotations
import os
from pathlib import Path
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / '.env')

# ── Fyers credentials ────────────────────────────────────────────────────────
FYERS_CLIENT_ID    = os.getenv('FYERS_CLIENT_ID', '')
FYERS_SECRET_KEY   = os.getenv('FYERS_SECRET_KEY', '')
FYERS_REDIRECT_URI = os.getenv('FYERS_REDIRECT_URI', 'http://127.0.0.1:8001/auth/callback')

# ── Automated login (no browser needed) ─────────────────────────────────────
# Username = your Fyers Client ID (e.g. "TK01248")
# PIN      = your 4-digit Fyers login PIN
# TOTP_KEY = the TOTP secret from Fyers account settings
#            (Settings → Security → External 2FA → "TOTP Key" / QR secret)
FYERS_USERNAME = os.getenv('FYERS_USERNAME', '')
FYERS_PIN      = os.getenv('FYERS_PIN', '')
FYERS_TOTP_KEY = os.getenv('FYERS_TOTP_KEY', '')

# ── Kotak credentials (order execution) ──────────────────────────────────────
KOTAK_CONSUMER_KEY = os.getenv('KOTAK_CONSUMER_KEY', '')
KOTAK_MOBILE       = os.getenv('KOTAK_MOBILE', '')
KOTAK_UCC          = os.getenv('KOTAK_UCC', '')
KOTAK_MPIN         = os.getenv('KOTAK_MPIN', '')
KOTAK_TOTP_KEY     = os.getenv('KOTAK_TOTP_KEY', '')

# ── UI access / auth ─────────────────────────────────────────────────────────
# GFLT_HOST:     bind address. 127.0.0.1 = localhost only (SSH tunnel). Set to
#                0.0.0.0 to allow private access over Tailscale/VPN.
# GFLT_PASSWORD: if set, the UI requires this password (cookie login). Blank ⇒
#                no auth (only safe when bound to 127.0.0.1 behind the tunnel).
# GFLT_SECRET:   server-side secret used to sign the session cookie.
UI_HOST     = os.getenv('GFLT_HOST', '0.0.0.0')
UI_PASSWORD = os.getenv('GFLT_PASSWORD', '')
UI_SECRET   = os.getenv('GFLT_SECRET', 'gflt-default-secret-change-me')

# ── Safety flag ──────────────────────────────────────────────────────────────
# When True, real MIS orders are placed.
# Set to False only for integration testing with mock responses.
# Env-driven (default True ⇒ no behavior change when LIVE_TRADING is unset).
# NOTE: this flag currently surfaces in the status API; actual paper-mode
# enforcement on Lightsail is the gflt_launch.py [PAPER EXEC SHIM] wrapper +
# absent Kotak credentials. Order-gating on this flag is a future change.
LIVE_TRADING = os.getenv('LIVE_TRADING', 'True').lower() == 'true'
# Paper exec shim toggle (read by the external launch wrapper; default off here
# so unset ⇒ no behavior change).
PAPER_SHIM_ENABLED = os.getenv('PAPER_SHIM_ENABLED', 'False').lower() == 'true'

# ── Execution broker ─────────────────────────────────────────────────────────
# 'kotak'  → place orders via Kotak Neo (zero brokerage), data still via Fyers
# 'fyers'  → place orders via Fyers (legacy)
EXECUTION_BROKER = os.getenv('EXECUTION_BROKER', 'kotak')

# When EXECUTION_BROKER='kotak' and Kotak is NOT authenticated, should orders
# fall back to Fyers? Default False — silently routing orders to a different
# broker/account is dangerous. Opt in only if you understand the consequences.
EXECUTION_FALLBACK_FYERS = os.getenv('EXECUTION_FALLBACK_FYERS', 'false').lower() == 'true'

# ── Strategy params (E4_ATR_TRAIL — must match paper trader exactly) ─────────
INIT_ATR_MULT  = 4.0
TRAIL_ATR_MULT = 1.5
ATR_PERIOD     = 14
MIN_GAP_PCT    = 0.3
MAX_GAP_PCT    = 1.0
TOP_N          = 5
SCAN_QUEUE_SIZE= 10      # Number of stocks to queue up for fallback selection
MIN_PRE_MARKET_VOLUME = 10_000  # Minimum pre-market volume required
QUOTE_FRESH_SECS = 5     # prev_close (Tier 1): use Fyers quote if its last-trade (tt) is within
                         # this many seconds at scan; else warehouse-fresh fallback; else skip symbol
RUPEE_SL_CAP     = 300   # per-trade hard loss cap in Rs (Tier 2): init SL = tighter of 4xATR or this

# ── Position sizing ──────────────────────────────────────────────────────────
MARGIN_PER_STOCK = int(os.getenv('MARGIN_PER_STOCK', '20000'))
LEVERAGE         = int(os.getenv('LEVERAGE', '5'))
PER_TRADE_RS     = MARGIN_PER_STOCK * LEVERAGE   # Rs.1L per position
MIN_QTY          = 10
MAX_PRICE        = 10_000                         # skip stocks > Rs.10K (qty < 10)

# ── Regime filters (same as paper trader) ────────────────────────────────────
E_FILTER_ON      = False
LONG_BIGAP_THR   = 1.25
ROLL_DAYS        = 30
NIFTY_5D_PCT     = 2.0
F_FILTER_ON      = True
F_NIFTY_THR      = 1.2
NIFTY_FYERS_SYM  = 'NSE:NIFTY50-INDEX'

# ── Timing (IST) ─────────────────────────────────────────────────────────────
SCAN_HHMM       = 915    # 9:15 AM IST  — entry orders placed
FORCE_EXIT_HHMM = 1525   # 3:25 PM IST  — all positions force-closed

# ── Auto mode (hands-off daily operation) ─────────────────────────────────────
# When auto mode is ON, the trader logs in (Fyers + Kotak), refreshes the
# warehouse, and arms itself each trading morning at AUTO_LOGIN_HHMM. The 09:15
# scan and 15:25 force-exit then run on their own.
AUTO_LOGIN_HHMM     = int(os.getenv('AUTO_LOGIN_HHMM', '900'))   # 9:00 AM IST
# Rolling local-data window: warehouse keeps only the last N days of 5m bars
# (oldest day dropped as today is added), so storage stays flat.
WAREHOUSE_KEEP_DAYS = int(os.getenv('WAREHOUSE_KEEP_DAYS', '30'))

# NSE trading holidays (YYYY-MM-DD, IST). Scans are skipped on weekends and on
# any date listed here. Update this list each year from the NSE holiday calendar.
NSE_HOLIDAYS = set(os.getenv('NSE_HOLIDAYS', '').split(',')) - {''}

# ── Risk limits ──────────────────────────────────────────────────────────────
CIRCUIT_BREAKER_RS    = -10_000   # Daily loss limit (combined real P&L)
MAX_LOSS_PER_STOCK_RS = -5_000    # Per-stock unrealized loss cap

# ── Order execution ──────────────────────────────────────────────────────────
ENTRY_LIMIT_BUFFER_PCT = 0.5  # % buffer for limit entry orders

# How long (seconds) to wait for an entry market order to fill before giving up
ENTRY_ORDER_TIMEOUT_S = 60

# How often (seconds) to poll the orderbook for fill/exit detection
ORDERBOOK_POLL_S      = 10

# How many times to retry a failed software exit before giving up (the resting
# broker-side SL remains as the hard backstop after retries are exhausted).
MAX_EXIT_RETRIES      = 5

# ── Scaling Out ──────────────────────────────────────────────────────────────
SCALE_OUT_ATR_MULT    = 2.0
SCALE_OUT_PCT         = 0.0

# ── Data integrity tick guards (same thresholds as paper trader) ─────────────
TICK_INSANE_ENTRY_PCT  = 0.08   # 8% from entry fill
TICK_INSANE_WHOUSE_PCT = 0.20   # 20% from warehouse prev_close

# Per-symbol tick-staleness guard. If an OPEN position has not received a fresh
# VALID tick within this many seconds, the trailing SL is operating on a frozen
# last_price (e.g. when the WS feed for that symbol delivers only entry-guard-
# rejected garbage while the connection still looks healthy). On staleness we pull
# a REST quote so the SL is re-evaluated on a real price, and force a resubscribe.
STALE_TICK_SECS = 30

# WS kill-switch: if the feed delivers no fresh tick for this many seconds during
# market hours, halt NEW auto-entries (don't trade blind) and alert CRITICAL. Open
# positions stay SL-protected via the REST staleness fallback. Auto-recovers on ticks.
WS_KILL_ENABLED = True
WS_KILL_SECS    = 120

# ── Cost stack (intraday equity MIS) — matches paper-trader exactly ──────────
BROKERAGE_PCT       = 0.0003
BROKERAGE_CAP       = 20.0
STT_INTRADAY_SELL   = 0.00025
TXN_PCT             = 0.0000297
SEBI_PER_CRORE      = 10.0
STAMP_DUTY_BUY      = 0.00003
GST_PCT             = 0.18
SLIPPAGE_PCT        = 0.0       # Zero slippage — fills are real broker fills

# ── Warehouse: own local store of 5m bars ────────────────────────────────────
# Populated by the nightly data-fetch script (fetch_history.py).
# If empty or missing for a symbol, compute_atr() falls back to a live
# Fyers /history REST call automatically — no external dependency needed.
WAREHOUSE_DIR = ROOT / 'data' / 'warehouse'
WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)

# ── Local data paths ─────────────────────────────────────────────────────────
DATA_DIR          = ROOT / 'data'
TOKEN_FILE        = DATA_DIR / 'token.json'          # legacy single-account token
TOKENS_DIR        = DATA_DIR / 'tokens'              # per-account tokens: {username}.json
CREDENTIALS_FILE  = DATA_DIR / 'credentials.json'   # legacy single-account creds
ACCOUNTS_FILE     = DATA_DIR / 'accounts.json'       # multi-account config
LIVE_STATE_FILE   = DATA_DIR / 'live_state.json'
TRADES_DIR        = DATA_DIR / 'trades'
DAILY_SUMMARY_CSV = DATA_DIR / 'daily_summary.csv'
LOG_DIR           = DATA_DIR / 'logs'

DATA_DIR.mkdir(exist_ok=True)
TOKENS_DIR.mkdir(exist_ok=True)
TRADES_DIR.mkdir(exist_ok=True)
LOG_DIR.mkdir(exist_ok=True)

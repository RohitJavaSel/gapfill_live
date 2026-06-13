"""
Test script — place a single SELL limit order via Kotak Neo to verify
the execution pipeline end-to-end.

Order details:
  Symbol : IDFCFIRSTB-EQ  (NSE:IDFCFIRSTB-EQ in Fyers notation)
  Side   : SELL (intraday MIS)
  Qty    : 10
  Type   : LIMIT
  Price  : 70.50

Run:
    python3 test_place_order.py
"""
import json
import logging
import sys
from pathlib import Path

# Make sure project root is on the path
ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s  %(levelname)-8s %(name)s: %(message)s',
    datefmt='%H:%M:%S',
)
log = logging.getLogger('test_order')

# ── Load Kotak credentials from accounts.json ─────────────────────────────────
ACCOUNTS_FILE = ROOT / 'data' / 'accounts.json'
accounts = json.loads(ACCOUNTS_FILE.read_text())
creds = accounts[0]   # first (and only) account

log.info("Using account: %s (%s)", creds['username'], creds.get('label', ''))

# ── Kotak login ───────────────────────────────────────────────────────────────
from backend.kotak_client import KotakClient   # noqa: E402

client = KotakClient(account_id=creds['username'])

log.info("Logging in to Kotak Neo (TOTP + MPIN)…")
try:
    client.auto_login(creds)
except Exception as e:
    log.error("Login FAILED: %s", e)
    sys.exit(1)

if not client.is_authenticated():
    log.error("Login returned but client is not authenticated — aborting.")
    sys.exit(1)

log.info("Login OK ✓")

# ── Order parameters ──────────────────────────────────────────────────────────
SYMBOL      = 'NSE:IDFCFIRSTB-EQ'   # Fyers-style (client strips the prefix)
QTY         = 10
SIDE        = -1        # -1 = SELL  (Fyers convention used by KotakClient)
ORDER_TYPE  = 1         # 1 = LIMIT  (Fyers code → mapped to 'L' by client)
LIMIT_PRICE = 70.50
TAG         = 'TEST_SELL'

log.info(
    "Placing order: SELL %d x %s @ %.2f LIMIT (MIS/intraday)",
    QTY, SYMBOL, LIMIT_PRICE,
)

oid = client.place_order(
    symbol      = SYMBOL,
    qty         = QTY,
    side        = SIDE,
    order_type  = ORDER_TYPE,
    limit_price = LIMIT_PRICE,
    tag         = TAG,
)

if oid:
    log.info("✅  Order placed successfully!  Order ID: %s", oid)
    log.info("Fetching order status from orderbook…")
    ob = client.get_orderbook()
    for o in ob:
        if o['id'] == oid:
            log.info("Order status: %s | tradedPrice: %s", o['status'], o['tradedPrice'])
            break
    else:
        log.info("Order %s not yet visible in orderbook (may still be pending).", oid)
else:
    log.error("❌  Order placement FAILED — check logs above for details.")
    sys.exit(1)

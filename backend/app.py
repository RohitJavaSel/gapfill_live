"""
FastAPI app for Gap-Fill LIVE Trader.

Routes:
  GET  /                          → frontend/index.html
  GET  /static/*                  → frontend assets

  GET  /api/settings              → legacy single-account credentials (masked)
  POST /api/settings              → save legacy credentials

  GET  /api/accounts              → list all accounts (credentials masked)
  POST /api/accounts              → add or update account
  DELETE /api/accounts/{username} → remove account

  POST /auth/auto                 → login ALL accounts via TOTP
  POST /auth/auto/{username}      → login ONE account via TOTP
  GET  /auth/start                → manual OAuth redirect (fallback)
  GET  /auth/callback             → exchange auth_code for token (fallback)

  GET  /api/status                → trader state + per-account status
  POST /api/start                 → start live trader (arm for 09:15 scan)
  POST /api/stop                  → stop + force-close all positions
  POST /api/scan_now              → force scan immediately
  GET  /api/orderbook             → live orderbook from Fyers (first auth account)
  GET  /api/positions             → broker net positions (first auth account)
  GET  /api/history               → daily_summary.csv as JSON
  GET  /api/warehouse/status      → coverage report (n_stocks_fresh, index_bars)
  POST /api/warehouse/refresh     → incremental refresh (bars since last stored)
  POST /api/warehouse/bootstrap   → bulk download last 60 days for all symbols
  POST /auth/kotak                → login ALL accounts via Kotak TOTP+MPIN
  POST /auth/kotak/{username}     → login ONE account via Kotak TOTP+MPIN
  WS   /ws                        → live status broadcasts
"""
from __future__ import annotations
import asyncio, csv as _csv, hashlib, json, logging
from pathlib import Path
from typing import Set

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from . import config
from .fyers_client import get_client
from .account_pool import get_pool
from .trader import get_trader
from .logging_setup import setup_logging

setup_logging(level=logging.INFO)
log = logging.getLogger(__name__)

ROOT         = Path(__file__).resolve().parent.parent
FRONTEND_DIR = ROOT / 'frontend'

app = FastAPI(title='Gap-Fill Live Trader')


# ── Auth (optional password login) ────────────────────────────────────────────
# Enabled only when GFLT_PASSWORD is set. Uses a signed session cookie so it
# also covers the WebSocket handshake. When disabled, behaviour is unchanged
# (localhost/tunnel-only deployments need no password).
_COOKIE = 'gflt_session'


def _ui_token() -> str:
    return hashlib.sha256(
        (config.UI_PASSWORD + config.UI_SECRET).encode()).hexdigest()


_LOGIN_HTML = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Gap-Fill — Login</title>
<style>body{background:#0d1117;color:#e6edf3;font-family:system-ui,sans-serif;
display:flex;align-items:center;justify-content:center;height:100vh;margin:0}
.box{background:#161b22;padding:32px;border-radius:12px;width:280px;
box-shadow:0 8px 30px rgba(0,0,0,.5)}h2{margin:0 0 16px}
input{width:100%;padding:10px;margin:8px 0;border-radius:6px;border:1px solid #30363d;
background:#0d1117;color:#e6edf3;box-sizing:border-box}
button{width:100%;padding:10px;margin-top:8px;border:0;border-radius:6px;
background:#238636;color:#fff;font-weight:600;cursor:pointer}
.err{color:#f85149;font-size:13px;min-height:18px}</style></head><body>
<div class="box"><h2>⚡ Gap-Fill Trader</h2>
<input id="pw" type="password" placeholder="Password" autofocus
 onkeydown="if(event.key==='Enter')go()"/>
<div class="err" id="err"></div><button onclick="go()">Log in</button></div>
<script>
async function go(){
  const r = await fetch('/api/login',{method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({password:document.getElementById('pw').value})});
  if(r.ok){location.href='/';}
  else{document.getElementById('err').textContent='Wrong password';}
}
</script></body></html>"""


@app.middleware('http')
async def _auth_middleware(request: Request, call_next):
    if not config.UI_PASSWORD:
        return await call_next(request)                 # auth disabled
    p = request.url.path
    if p in ('/login', '/api/login', '/favicon.ico'):
        return await call_next(request)
    if request.cookies.get(_COOKIE) == _ui_token():
        return await call_next(request)
    if p.startswith('/api') or p == '/ws':
        return JSONResponse({'error': 'unauthorized'}, status_code=401)
    return RedirectResponse('/login')


@app.get('/login', response_class=HTMLResponse)
def login_page():
    resp = HTMLResponse(_LOGIN_HTML)
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    return resp

@app.get('/', response_class=HTMLResponse)
def index_page():
    with open(FRONTEND_DIR / "index.html", "r") as f:
        html = f.read()
    resp = HTMLResponse(html)
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    return resp


@app.post('/api/login')
async def login_submit(request: Request):
    try:
        body = await request.json()
        pw = (body or {}).get('password', '')
    except Exception:
        pw = ''
    if config.UI_PASSWORD and pw == config.UI_PASSWORD:
        resp = JSONResponse({'ok': True})
        resp.set_cookie(_COOKIE, _ui_token(), httponly=True, samesite='lax',
                        max_age=60 * 60 * 24 * 7)
        return resp
    return JSONResponse({'error': 'wrong password'}, status_code=401)


app.mount('/static', StaticFiles(directory=str(FRONTEND_DIR)), name='static')


# ── WebSocket manager ─────────────────────────────────────────────────────────
class WSManager:
    def __init__(self):
        self.clients: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.clients.add(ws)

    def disconnect(self, ws: WebSocket):
        self.clients.discard(ws)

    async def broadcast(self, payload: dict):
        dead = []
        for ws in list(self.clients):
            try:
                await ws.send_text(json.dumps(payload, default=str))
            except Exception:
                dead.append(ws)
        for d in dead:
            self.disconnect(d)


ws_mgr = WSManager()

# Captured at startup so background/WS threads can schedule coroutines on the
# server's main event loop (asyncio.get_event_loop() does not work off-thread).
_main_loop: asyncio.AbstractEventLoop | None = None


def _broadcast_sync(payload: dict):
    """Thread-safe broadcast — callable from the WS tick thread."""
    loop = _main_loop
    if loop is None or not loop.is_running():
        return
    try:
        asyncio.run_coroutine_threadsafe(ws_mgr.broadcast(payload), loop)
    except Exception:
        pass


get_trader().broadcast = _broadcast_sync





# ── Auth — headless ────────────────────────────────────────────────────────
@app.post('/auth/fyers')
def auth_fyers_headless():
    """Login Fyers using .env headless credentials."""
    pool = get_pool()
    try:
        return pool.login_fyers()
    except Exception as e:
        log.exception("fyers login failed")
        return JSONResponse({'error': str(e)}, status_code=500)


@app.post('/auth/kotak')
def auth_kotak_headless():
    """Login Kotak using .env headless credentials."""
    pool = get_pool()
    try:
        return pool.login_kotak()
    except Exception as e:
        log.exception("kotak login failed")
        return JSONResponse({'error': str(e)}, status_code=500)


# ── Auth — manual OAuth fallback (browser redirect) ───────────────────────────
@app.get('/auth/start')
def auth_start():
    fy = get_client()
    try:
        return RedirectResponse(fy.get_login_url())
    except Exception as e:
        return JSONResponse({'error': str(e)}, status_code=500)


@app.get('/auth/callback')
def auth_callback(request: Request):
    auth_code = request.query_params.get('auth_code')
    if not auth_code:
        return JSONResponse({'error': 'auth_code missing'}, status_code=400)
    try:
        get_client().exchange_auth_code(auth_code)
    except Exception as e:
        log.exception("token exchange failed")
        return JSONResponse({'error': str(e)}, status_code=500)
    return RedirectResponse('/?auth=ok')


# ── Status ────────────────────────────────────────────────────────────────────
@app.get('/api/status')
def api_status():
    pool = get_pool()
    tr   = get_trader()
    return {
        'authenticated':    pool.can_trade(),
        'fyers_authenticated': pool.get_data_client() is not None,
        'kotak_authenticated': pool.get_execution_client() is not None,
        'trader':           tr.status(),
        'config': {
            'per_trade_rs':          config.PER_TRADE_RS,
            'margin_per_stock':      config.MARGIN_PER_STOCK,
            'leverage':              config.LEVERAGE,
            'top_n':                 config.TOP_N,
            'gap_min_pct':           config.MIN_GAP_PCT,
            'gap_max_pct':           config.MAX_GAP_PCT,
            'init_atr_mult':         config.INIT_ATR_MULT,
            'trail_atr_mult':        config.TRAIL_ATR_MULT,
            'atr_period':            config.ATR_PERIOD,
            'force_exit_hhmm':       config.FORCE_EXIT_HHMM,
            'circuit_breaker_rs':    config.CIRCUIT_BREAKER_RS,
            'max_loss_per_stock_rs': config.MAX_LOSS_PER_STOCK_RS,
            'f_filter_on':           config.F_FILTER_ON,
            'f_nifty_thr':           config.F_NIFTY_THR,
            'e_filter_on':           config.E_FILTER_ON,
            'max_price':             config.MAX_PRICE,
            'live_trading':          config.LIVE_TRADING,
        },
    }


@app.get('/api/kotak/portfolio')
def api_kotak_portfolio():
    pool = get_pool()
    client = pool.get_execution_client()
    if not client:
        return JSONResponse({'error': 'Kotak not authenticated'}, status_code=400)
    
    limits = client.get_limits()
    positions = client.get_positions()
    
    # Kotak limits response usually has a nested structure. We'll pass it raw to the frontend
    # and extract what we need in JS, or we can just pass the whole dict.
    return {
        'limits': limits,
        'positions': positions
    }


# ── Controls ──────────────────────────────────────────────────────────────────
@app.post('/api/start')
def api_start():
    pool = get_pool()
    if not pool.get_data_client():
        return JSONResponse({'error': 'No Fyers data login. Log in to Fyers first.'},
                            status_code=400)
    if not pool.get_execution_client():
        return JSONResponse({'error': 'No execution (Kotak) accounts authenticated. '
                                      'Log in to Kotak first.'}, status_code=400)
    tr = get_trader()
    tr.start()
    return {'ok': True, 'state': tr.state, 'status': tr.status()}


@app.post('/api/stop')
def api_stop():
    tr = get_trader()
    tr.stop()
    return {'ok': True, 'state': tr.state, 'status': tr.status()}


@app.post('/api/auto_mode')
async def api_auto_mode(request: Request):
    """Toggle hands-off auto mode (daily auto login + warehouse refresh + arm)."""
    try:
        body = await request.json()
    except Exception:
        body = {}
    enabled = bool(body.get('enabled', False))
    tr = get_trader()
    tr.set_auto_mode(enabled)
    return {'ok': True, 'auto_mode': tr.auto_mode}


@app.post('/api/scan_now')
def api_scan_now():
    pool = get_pool()
    if not pool.can_trade():
        return JSONResponse({'error': 'Not ready: need a Fyers data login and at '
                                      'least one Kotak execution account.'},
                            status_code=400)
    tr = get_trader()
    try:
        tr.force_scan()
        return {
            'ok':      True,
            'picks':   len(tr.positions),
            'pending': len(tr.pending_entries),
            'status':  tr.status(),
        }
    except Exception as e:
        log.exception("scan_now failed")
        return JSONResponse({'error': str(e)}, status_code=500)


# ── Test order (dev/verification only) ───────────────────────────────────────
@app.post('/api/test_order')
async def api_test_order(request: Request):
    """Place a single test order to verify Kotak execution from this server's IP.

    Body (JSON):
      symbol      : Fyers-style symbol, e.g. "NSE:IDFCFIRSTB-EQ"
      qty         : int, e.g. 10
      side        : "BUY" or "SELL"
      limit_price : float, e.g. 70.50
      username    : (optional) target account username; defaults to first account

    The endpoint logs in the Kotak account (TOTP) on every call so it works
    without a prior /auth/kotak call — useful for quick smoke tests.
    """
    from .kotak_client import KotakClient
    from .account_pool import get_pool as _pool
    import json as _json

    # Fyers order-type / side codes
    ORDER_TYPE_LIMIT = 1
    SIDE_BUY         = 1
    SIDE_SELL        = -1

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({'error': 'invalid JSON body'}, status_code=400)

    symbol      = body.get('symbol', 'NSE:IDFCFIRSTB-EQ')
    qty         = int(body.get('qty', 10))
    side_str    = body.get('side', 'SELL').upper()
    limit_price = float(body.get('limit_price', 70.50))
    username    = body.get('username', '')

    side = SIDE_SELL if side_str == 'SELL' else SIDE_BUY

    # Find credentials for the target account
    pool = _pool()
    all_accounts = pool.get_accounts_masked.__self__._accounts if hasattr(
        pool.get_accounts_masked, '__self__') else []
    # Read accounts directly from file to get unmasked credentials
    from . import config as _cfg
    import json as _j
    raw_accounts = _j.loads(_cfg.ACCOUNTS_FILE.read_text()) if _cfg.ACCOUNTS_FILE.exists() else []
    target = next(
        (a for a in raw_accounts
         if not username or a.get('username') == username),
        None
    )
    if not target:
        return JSONResponse({'error': 'No matching account found'}, status_code=404)

    acc_id = target['username']

    # Fresh Kotak login for this call
    kc = KotakClient(account_id=acc_id)
    try:
        kc.auto_login(target)
    except Exception as e:
        log.exception("test_order: Kotak login failed for %s", acc_id)
        return JSONResponse({'error': f'Kotak login failed: {e}'}, status_code=502)

    if not kc.is_authenticated():
        return JSONResponse({'error': 'Kotak login returned but not authenticated'},
                            status_code=502)

    log.info("[TEST] Placing %s %d x %s @ %.2f via %s",
             side_str, qty, symbol, limit_price, acc_id)

    import time
    oid = kc.place_order(
        symbol      = symbol,
        qty         = qty,
        side        = side,
        order_type  = ORDER_TYPE_LIMIT,
        limit_price = limit_price,
        tag         = f'TEST_{int(time.time())}',
    )

    if oid:
        log.info("[TEST] ✅ Order placed: %s", oid)
        # Fetch order status from orderbook
        ob = kc.get_orderbook()
        order_status = next((o for o in ob if o['id'] == oid), None)
        return {
            'ok':           True,
            'order_id':     oid,
            'account':      acc_id,
            'symbol':       symbol,
            'side':         side_str,
            'qty':          qty,
            'limit_price':  limit_price,
            'order_status': order_status,
        }
    else:
        log.error("[TEST] ❌ Order placement failed for %s", acc_id)
        return JSONResponse(
            {'error': 'Order placement failed — check server logs for details.'},
            status_code=502)



# ── Broker data pass-throughs ─────────────────────────────────────────────────
@app.get('/api/orderbook')
def api_orderbook():
    """Live orderbook from the execution broker (first trading account)."""
    trading = get_pool().get_trading_accounts()
    if not trading:
        return JSONResponse({'error': 'No execution account authenticated.'},
                            status_code=401)
    _, exec_cl = trading[0]
    return {'orders': exec_cl.get_orderbook()}


@app.get('/api/positions')
def api_broker_positions():
    """Net positions from the execution broker (first trading account)."""
    trading = get_pool().get_trading_accounts()
    if not trading:
        return JSONResponse({'error': 'No execution account authenticated.'},
                            status_code=401)
    _, exec_cl = trading[0]
    return {'positions': exec_cl.get_positions()}


# ── History ───────────────────────────────────────────────────────────────────
@app.get('/api/history')
def api_history():
    f = config.DAILY_SUMMARY_CSV
    if not f.exists():
        return []
    rows = []
    try:
        with f.open(encoding='utf-8') as fh:
            for row in _csv.DictReader(fh):
                def _f(k): return float(row.get(k) or 0)
                def _i(k): return int(float(row.get(k) or 0))
                rows.append({
                    'date':            row.get('date', ''),
                    'n_picks':         _i('n_picks'),
                    'net_pnl':         _f('net_pnl'),
                    'gross_pnl':       _f('gross_pnl'),
                    'total_costs':     _f('total_costs'),
                    'wr_pct':          _f('wr_pct'),
                    'breaker_tripped': row.get('breaker_tripped', 'False') == 'True',
                })
    except Exception as e:
        log.warning("history read failed: %s", e)
    return rows


# ── Warehouse (local OHLCV store) ─────────────────────────────────────────────
@app.get('/api/warehouse/status')
def api_warehouse_status():
    """Coverage report for the local OHLCV warehouse."""
    from . import warehouse
    try:
        s = warehouse.status()
        return {
            'n_stocks_fresh': s['n_stocks_fresh'],
            'n_stocks_total': s['n_stocks_total'],
            'index_bars':     s['index_bars'],
            'empty_symbols':  [r['symbol'] for r in s['stocks'] if r['bars'] == 0],
            'sample':         s['stocks'][:5],
        }
    except Exception as e:
        log.exception("warehouse status failed")
        return JSONResponse({'error': str(e)}, status_code=500)


@app.post('/api/warehouse/bootstrap')
def api_warehouse_bootstrap(days: int = 60):
    """Initial bulk download of last `days` of 5m bars for every stock + NIFTY."""
    fy = get_client()
    if not fy or not fy.is_authenticated():
        return JSONResponse({'error': 'Not authenticated.'}, status_code=400)
    from . import warehouse
    try:
        res = warehouse.bootstrap(fy, days=days)
        return {'ok': True, 'result': res}
    except Exception as e:
        log.exception("warehouse bootstrap failed")
        return JSONResponse({'error': str(e)}, status_code=500)


@app.post('/api/warehouse/refresh')
def api_warehouse_refresh():
    """Incremental refresh: fetch bars since last stored datetime per symbol."""
    fy = get_client()
    if not fy or not fy.is_authenticated():
        return JSONResponse({'error': 'Not authenticated.'}, status_code=400)
    from . import warehouse
    try:
        res = warehouse.run_daily(fy)
        return {'ok': True, 'result': res}
    except Exception as e:
        log.exception("warehouse refresh failed")
        return JSONResponse({'error': str(e)}, status_code=500)


# ── WebSocket ─────────────────────────────────────────────────────────────────
@app.websocket('/ws')
async def ws_endpoint(ws: WebSocket):
    # HTTP middleware doesn't cover WebSockets — check the session cookie here.
    if config.UI_PASSWORD and ws.cookies.get(_COOKIE) != _ui_token():
        await ws.close(code=1008)
        return
    await ws_mgr.connect(ws)
    try:
        await ws.send_text(json.dumps(get_trader().status(), default=str))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        ws_mgr.disconnect(ws)


# ── Background loop ───────────────────────────────────────────────────────────
@app.on_event('startup')
async def _startup():
    global _main_loop
    _main_loop = asyncio.get_running_loop()
    asyncio.create_task(_bg_loop())


async def _bg_loop():
    tr = get_trader()
    while True:
        try:
            tr.auto_tick()          # auto mode: daily login + warehouse + arm
            tr.maybe_scan()
            tr.maybe_force_exit()
            tr.poll_open_positions()
            await ws_mgr.broadcast(tr.status())
        except Exception as e:
            log.warning("bg loop error: %s", e)
        await asyncio.sleep(10)   # 10s loop for live trading

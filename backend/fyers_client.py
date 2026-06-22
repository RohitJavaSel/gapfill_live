"""
Fyers REST + WebSocket wrapper for LIVE trading.

Supports both single-account (legacy) and multi-account operation.
Pass account_id=username to FyersClient() to get a per-account instance
with its own token stored at data/tokens/{username}.json.
"""
from __future__ import annotations
import base64, hashlib, hmac, json, logging, struct, threading, time
from datetime import datetime, date
from pathlib import Path
from typing import Callable, Optional
from urllib.parse import urlparse, parse_qs

import pytz
import requests
from fyers_apiv3 import fyersModel

from . import config

log = logging.getLogger(__name__)
IST = pytz.timezone('Asia/Kolkata')

# ── Fyers order-type constants ────────────────────────────────────────────────
ORDER_TYPE_MARKET = 2
ORDER_TYPE_LIMIT  = 1
ORDER_TYPE_SL_L   = 3
ORDER_TYPE_SL_M   = 4

SIDE_BUY  =  1
SIDE_SELL = -1

STATUS_CANCELLED = 1
STATUS_TRADED    = 2
STATUS_TRANSIT   = 4
STATUS_REJECTED  = 5
STATUS_PENDING   = 6

# ── WS hard-reconnect (recover from Fyers error -99 server-side state) ────────
# After ~24h of uptime Fyers' WS returns code -99 "Please provide less than 5000
# symbols" on subscribe — server-side state accumulation on a still-open socket,
# NOT a socket drop. Only a full TCP close+reopen clears it (the SDK's
# reconnect=True and force_resubscribe() both reuse the corrupted connection).
WS_ERR_HARD_RECONNECT_CODE        = -99
WS_HARD_RECONNECT_ERROR_THRESHOLD = 3      # consecutive -99s before a hard reconnect
WS_HARD_RECONNECT_COOLDOWN_SEC    = 300    # min seconds between hard reconnects
WS_HARD_RECONNECT_PAUSE_SEC       = 3      # pause after close so Fyers releases state


class FyersClient:
    """Per-account Fyers client. account_id = Fyers username (e.g. 'TK01248').

    Each client carries its OWN Fyers app credentials (client_id / secret_key /
    redirect_uri). When any of these is blank it falls back to the shared app
    configured in .env, so legacy single-app setups keep working unchanged.
    """

    def __init__(self, account_id: Optional[str] = None,
                 client_id: Optional[str] = None,
                 secret_key: Optional[str] = None,
                 redirect_uri: Optional[str] = None):
        self.account_id = account_id   # None = legacy single-account mode
        # Per-account app credentials, falling back to the shared .env app.
        self.client_id    = client_id    or config.FYERS_CLIENT_ID
        self.secret_key   = secret_key   or config.FYERS_SECRET_KEY
        self.redirect_uri = redirect_uri or config.FYERS_REDIRECT_URI
        self._fyers: Optional[fyersModel.FyersModel] = None
        self._access_token: Optional[str] = None
        self._token_date: Optional[date] = None
        self._ws = None
        self._on_tick: Optional[Callable] = None
        self._last_tick_time: float = 0.0       # epoch of last WS tick received
        self._ws_start_cooldown_until: float = 0.0  # don't restart WS before this epoch
        # Full set of symbols we WANT subscribed. On every (re)connect we
        # resubscribe this entire set, so an auto-reconnect never silently drops
        # the position symbols added after start_ws().
        self._desired_symbols: set = set()
        # WS hard-reconnect state: streak of consecutive -99 errors, and the
        # epoch of the last hard reconnect (for the cooldown).
        self._consecutive_ws_errors = 0
        self._last_hard_reconnect_at = 0.0
        self._load_persisted_token()

    def set_app_credentials(self, client_id: Optional[str] = None,
                            secret_key: Optional[str] = None,
                            redirect_uri: Optional[str] = None):
        """Update this account's app credentials. Blank values are ignored
        (keep existing), so editing one field never wipes the others."""
        if client_id:
            self.client_id = client_id
        if secret_key:
            self.secret_key = secret_key
        if redirect_uri:
            self.redirect_uri = redirect_uri

    # ── Token file path (per-account or legacy) ───────────────────────────────
    @property
    def _token_file(self) -> Path:
        if self.account_id:
            return config.TOKENS_DIR / f"{self.account_id}.json"
        return config.TOKEN_FILE

    # ── Token persistence ─────────────────────────────────────────────────────
    def _load_persisted_token(self):
        if not self._token_file.exists():
            return
        try:
            data = json.loads(self._token_file.read_text())
            d = date.fromisoformat(data['date'])
            if d == datetime.now(IST).date():
                self._access_token = data['token']
                self._token_date   = d
                self._init_rest_client()
                log.info("Loaded token for %s from %s",
                         self.account_id or 'default', d)
        except Exception as e:
            log.warning("Could not load token for %s: %s", self.account_id, e)

    def _save_token(self):
        if not self._access_token:
            return
        self._token_file.write_text(json.dumps({
            'token': self._access_token,
            'date':  datetime.now(IST).date().isoformat(),
        }))

    def is_authenticated(self) -> bool:
        if self._access_token is None or self._fyers is None:
            return False
        # Fyers tokens expire daily (~midnight IST). A process left running
        # across midnight would otherwise keep using a now-invalid token.
        if self._token_date != datetime.now(IST).date():
            log.warning("[%s] Token dated %s is stale — re-login required",
                        self.account_id or 'default', self._token_date)
            return False
        return True

    # ── TOTP helper ───────────────────────────────────────────────────────────
    @staticmethod
    def _totp(key: str, time_step: int = 30, digits: int = 6) -> str:
        key_bytes = base64.b32decode(key.upper() + '=' * ((8 - len(key) % 8) % 8))
        counter   = struct.pack('>Q', int(time.time() / time_step))
        mac       = hmac.new(key_bytes, counter, hashlib.sha1).digest()
        offset    = mac[-1] & 0x0F
        binary    = struct.unpack('>L', mac[offset:offset + 4])[0] & 0x7FFFFFFF
        return str(binary)[-digits:].zfill(digits)

    # ── Credentials (legacy single-account) ───────────────────────────────────
    @staticmethod
    def load_credentials() -> dict:
        try:
            if config.CREDENTIALS_FILE.exists():
                return json.loads(config.CREDENTIALS_FILE.read_text(encoding='utf-8'))
        except Exception:
            pass
        return {
            'username': getattr(config, 'FYERS_USERNAME', ''),
            'pin':      getattr(config, 'FYERS_PIN', ''),
            'totp_key': getattr(config, 'FYERS_TOTP_KEY', ''),
        }

    @staticmethod
    def save_credentials(username: str, pin: str, totp_key: str):
        data = {'username': username, 'pin': pin, 'totp_key': totp_key}
        config.CREDENTIALS_FILE.write_text(json.dumps(data, indent=2), encoding='utf-8')
        try:
            config.CREDENTIALS_FILE.chmod(0o600)
        except Exception:
            pass

    # ── Automated TOTP login ──────────────────────────────────────────────────
    def auto_login(self, credentials: Optional[dict] = None) -> str:
        """Fully automated login via TOTP + PIN. No browser needed.

        credentials: dict with keys 'username', 'pin', 'totp_key'.
                     If None, falls back to data/credentials.json (legacy mode).
        Returns access_token on success, raises RuntimeError on failure.
        """
        creds    = credentials or self.load_credentials()
        username = creds.get('username', '').strip()
        pin      = creds.get('pin', '').strip()
        totp_key = creds.get('totp_key', '').strip()

        # Adopt this account's own Fyers app credentials if the account dict
        # carries them (blank values keep whatever was set on the client / .env).
        self.set_app_credentials(
            (creds.get('client_id')    or '').strip() or None,
            (creds.get('secret_key')   or '').strip() or None,
            (creds.get('redirect_uri') or '').strip() or None,
        )

        if not username or not pin or not totp_key:
            raise RuntimeError(
                "Credentials not set. Use the Accounts tab to enter username, "
                "PIN, and TOTP key.")
        if not self.client_id or not self.secret_key:
            raise RuntimeError(
                "Fyers app credentials not set for this account. Enter the "
                "account's own Client ID + Secret Key in the Accounts tab "
                "(or configure a shared app in .env).")

        hdrs = {
            'Accept':          'application/json',
            'Accept-Language': 'en-US,en;q=0.9',
            'User-Agent':      ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
                                'AppleWebKit/537.36 (KHTML, like Gecko) '
                                'Chrome/112.0.0.0 Safari/537.36'),
        }
        s = requests.Session()
        s.headers.update(hdrs)

        # Step 1 — send OTP
        log.info("auto_login [%s]: step 1 — send_login_otp", username)
        r1 = s.post(
            'https://api-t2.fyers.in/vagator/v2/send_login_otp_v2',
            data=f'{{"fy_id":"{base64.b64encode(username.encode()).decode()}","app_id":"2"}}',
        )
        if r1.status_code != 200:
            raise RuntimeError(f"send_login_otp failed [{r1.status_code}]: {r1.text}")
        request_key = r1.json()['request_key']

        # Step 2 — verify TOTP
        log.info("auto_login [%s]: step 2 — verify_otp", username)
        r2 = s.post(
            'https://api-t2.fyers.in/vagator/v2/verify_otp',
            data=f'{{"request_key":"{request_key}","otp":{self._totp(totp_key)}}}',
        )
        if r2.status_code != 200:
            raise RuntimeError(f"verify_otp failed [{r2.status_code}]: {r2.text}")
        request_key = r2.json()['request_key']

        # Step 3 — verify PIN
        log.info("auto_login [%s]: step 3 — verify_pin", username)
        pin_b64 = base64.b64encode(str(pin).encode()).decode()
        r3 = s.post(
            'https://api-t2.fyers.in/vagator/v2/verify_pin_v2',
            data=(f'{{"request_key":"{request_key}",'
                  f'"identity_type":"pin","identifier":"{pin_b64}"}}'),
        )
        if r3.status_code != 200:
            raise RuntimeError(f"verify_pin failed [{r3.status_code}]: {r3.json()}")
        tmp_token = r3.json()['data']['access_token']

        # Step 4 — get auth_code (Fyers APIv3 token endpoint).
        # The old v2 endpoint (api.fyers.in/api/v2/token) was deprecated and now
        # returns HTTP 410; v3 lives on api-t1.fyers.in. The OTP/PIN steps above
        # still run on the v2 vagator host.
        log.info("auto_login [%s]: step 4 — generate auth_code", username)
        # client_id is "{app_id}-{appType}" (e.g. "L9MABCDEF-100").
        if '-' in self.client_id:
            app_id, app_type = self.client_id.rsplit('-', 1)
        else:
            app_id, app_type = self.client_id[:-4], '100'
        r4 = s.post(
            'https://api-t1.fyers.in/api/v3/token',
            headers={**hdrs,
                     'authorization': f'Bearer {tmp_token}',
                     'content-type':  'application/json; charset=UTF-8'},
            data=(f'{{"fyers_id":"{username}","app_id":"{app_id}",'
                  f'"redirect_uri":"{self.redirect_uri}",'
                  f'"appType":"{app_type}","code_challenge":"","state":"gflt",'
                  f'"scope":"","nonce":"","response_type":"code","create_cookie":true}}'),
            allow_redirects=False,
        )
        if r4.status_code not in (308, 302, 200):
            raise RuntimeError(f"auth_code step failed [{r4.status_code}]: {r4.text}")
        url       = r4.json().get('Url') or r4.headers.get('Location', '')
        auth_code = parse_qs(urlparse(url).query).get('auth_code', [None])[0]
        if not auth_code:
            raise RuntimeError(f"Could not extract auth_code from URL: {url}")

        # Step 5 — exchange for final access_token
        log.info("auto_login [%s]: step 5 — generate_token", username)
        session = fyersModel.SessionModel(
            client_id    = self.client_id,
            secret_key   = self.secret_key,
            redirect_uri = self.redirect_uri,
            response_type= 'code',
            grant_type   = 'authorization_code',
        )
        session.set_token(auth_code)
        resp = session.generate_token()
        if resp.get('s') != 'ok' or 'access_token' not in resp:
            raise RuntimeError(f"generate_token failed: {resp}")

        self._access_token = resp['access_token']
        self._token_date   = datetime.now(IST).date()
        self._save_token()
        self._init_rest_client()
        log.info("auto_login [%s]: SUCCESS — token saved for %s",
                 username, self._token_date)
        return self._access_token

    # ── Manual OAuth (fallback) ───────────────────────────────────────────────
    def get_login_url(self) -> str:
        if not self.client_id or not self.secret_key:
            raise RuntimeError("Fyers app credentials (client_id / secret_key) not set")
        session = fyersModel.SessionModel(
            client_id    = self.client_id,
            secret_key   = self.secret_key,
            redirect_uri = self.redirect_uri,
            response_type= 'code',
            grant_type   = 'authorization_code',
        )
        return session.generate_authcode()

    def exchange_auth_code(self, auth_code: str) -> str:
        session = fyersModel.SessionModel(
            client_id    = self.client_id,
            secret_key   = self.secret_key,
            redirect_uri = self.redirect_uri,
            response_type= 'code',
            grant_type   = 'authorization_code',
        )
        session.set_token(auth_code)
        resp = session.generate_token()
        if resp.get('s') != 'ok' or 'access_token' not in resp:
            raise RuntimeError(f"Token exchange failed: {resp}")
        self._access_token = resp['access_token']
        self._token_date   = datetime.now(IST).date()
        self._save_token()
        self._init_rest_client()
        return self._access_token

    def _init_rest_client(self):
        self._fyers = fyersModel.FyersModel(
            client_id = self.client_id,
            token     = self._access_token,
            is_async  = False,
            log_path  = '',
        )

    # ── Profile ───────────────────────────────────────────────────────────────
    def get_profile(self) -> dict:
        if not self._fyers:
            return {'error': 'not authenticated'}
        try:
            return self._fyers.get_profile()
        except Exception as e:
            return {'error': str(e)}

    # ── Quotes ────────────────────────────────────────────────────────────────
    def get_quotes(self, symbols: list) -> dict:
        if not self._fyers:
            return {}
        try:
            resp = self._fyers.quotes({'symbols': ','.join(symbols)})
            if resp.get('s') != 'ok':
                return {}
            return {item['n']: item['v'] for item in resp.get('d', [])}
        except Exception as e:
            log.warning("quotes() failed: %s", e)
            return {}

    # ── History ───────────────────────────────────────────────────────────────
    def get_history(self, symbol: str, resolution: str,
                    from_dt: datetime, to_dt: datetime) -> list:
        if not self._fyers:
            return []
        delays = [2, 5, 10]
        for attempt, retry_delay in enumerate(delays + [None]):
            try:
                resp = self._fyers.history({
                    'symbol':     symbol,
                    'resolution': resolution,
                    'date_format':'0',
                    'range_from': str(int(from_dt.timestamp())),
                    'range_to':   str(int(to_dt.timestamp())),
                    'cont_flag':  '1',
                })
                if resp.get('s') != 'ok':
                    if resp.get('code') == 429 and retry_delay is not None:
                        log.warning("history rate-limited, retrying in %ds", retry_delay)
                        time.sleep(retry_delay)
                        continue
                    return []
                return resp.get('candles', [])
            except Exception as e:
                log.warning("history(%s) failed: %s", symbol, e)
                return []
        return []

    # ── Orders ────────────────────────────────────────────────────────────────
    def place_order(self, symbol: str, qty: int, side: int,
                    order_type: int, stop_price: float = 0,
                    limit_price: float = 0, tag: str = '') -> Optional[str]:
        if not self._fyers:
            log.error("place_order: not authenticated (%s)", self.account_id)
            return None
        data = {
            'symbol':       symbol,
            'qty':          qty,
            'type':         order_type,
            'side':         side,
            'productType':  'INTRADAY',
            'limitPrice':   limit_price,
            'stopPrice':    round(stop_price, 2),
            'validity':     'DAY',
            'disclosedQty': 0,
            'offlineOrder': False,
            'stopLoss':     0,
            'takeProfit':   0,
            'orderTag':     tag[:20] if tag else 'GFLT',
        }
        try:
            resp = self._fyers.place_order(data=data)
            log.info("[%s] place_order %s qty=%d side=%d → %s",
                     self.account_id, symbol, qty, side, resp)
            if resp.get('s') == 'ok':
                return str(resp.get('id', ''))
            log.error("[%s] place_order failed: %s", self.account_id, resp)
            return None
        except Exception as e:
            log.error("[%s] place_order exception: %s", self.account_id, e)
            return None

    def cancel_order(self, order_id: str) -> bool:
        if not self._fyers:
            return False
        try:
            resp = self._fyers.cancel_order(data={'id': order_id})
            ok = resp.get('s') == 'ok'
            log.info("[%s] cancel_order %s → %s", self.account_id, order_id,
                     'OK' if ok else resp)
            return ok
        except Exception as e:
            log.warning("[%s] cancel_order exception: %s", self.account_id, e)
            return False

    def get_orderbook(self) -> list:
        if not self._fyers:
            return []
        try:
            resp = self._fyers.orderbook()
            if resp.get('s') != 'ok':
                return []
            return resp.get('orderBook', [])
        except Exception as e:
            log.warning("[%s] orderbook() failed: %s", self.account_id, e)
            return []

    def get_positions(self) -> list:
        if not self._fyers:
            return []
        try:
            resp = self._fyers.positions()
            if resp.get('s') != 'ok':
                return []
            return resp.get('netPositions', [])
        except Exception as e:
            log.warning("[%s] positions() failed: %s", self.account_id, e)
            return []

    def get_order_status(self, order_id: str) -> Optional[dict]:
        for o in self.get_orderbook():
            if str(o.get('id', '')) == str(order_id):
                return o
        return None

    # ── WebSocket ─────────────────────────────────────────────────────────────
    def start_ws(self, symbols: list, on_tick: Callable[[list], None]):
        import threading
        from fyers_apiv3.FyersWebsocket import data_ws
        now = time.time()
        if now < self._ws_start_cooldown_until:
            log.info("[%s] WS start_ws: cooldown active (%.0fs left), skipping",
                     self.account_id, self._ws_start_cooldown_until - now)
            return
        self._ws_start_cooldown_until = now + 15  # 15-second cooldown between restarts

        # Tear down ANY previous socket/thread FIRST. Critical: the old code created
        # the new FyersDataSocket before the "old thread alive" guard, so every restart
        # leaked a socket (and its SDK reconnect threads). Combined with reconnect=True
        # (the SDK's own auto-reconnect spawning threads) this leaked ~9 threads/min
        # until pthread_create failed with "can't start new thread" → the WS could no
        # longer stay alive (2026-06-22 session). We now own reconnection ourselves
        # (maybe_scan / _hard_reconnect) with reconnect=False, one socket at a time.
        self._teardown_ws()

        access = f"{self.client_id}:{self._access_token}"
        self._on_tick = on_tick
        self._desired_symbols = set(symbols)
        self._last_tick_time = 0.0  # reset so staleness check starts fresh
        self._ws = data_ws.FyersDataSocket(
            access_token  = access,
            log_path      = '',
            litemode      = False,
            write_to_file = False,
            reconnect     = False,   # WE own reconnection; SDK auto-reconnect leaks threads
            on_connect    = self._ws_on_connect,
            on_close      = self._ws_on_close,
            on_error      = self._ws_on_error,
            on_message    = self._ws_on_msg,
        )
        self._ws_thread = threading.Thread(target=self._ws_run, daemon=True)
        self._ws_thread.start()
        log.info("[%s] WS start_ws: new socket (reconnect=False) + thread launched", self.account_id)

    def _teardown_ws(self):
        """Fully close the previous socket and join its thread so threads don't leak
        across restarts. Best-effort; bounded join so the caller never blocks long."""
        old = self._ws
        self._ws = None
        if old is not None:
            try:
                old.close_connection()
            except Exception:
                pass
        t = getattr(self, '_ws_thread', None)
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(timeout=2.0)

    def subscribe_symbols(self, symbols: list):
        # Always record the intent so a reconnect resubscribes these, even if
        # the socket isn't up yet right now.
        new = [s for s in symbols if s not in self._desired_symbols]
        self._desired_symbols.update(symbols)
        if not self._ws or not new:
            return
        try:
            self._ws.subscribe(symbols=new, data_type='SymbolUpdate')
            log.info("[%s] WS: subscribed %d new symbols", self.account_id, len(new))
        except Exception as e:
            log.warning("[%s] WS subscribe failed: %s", self.account_id, e)

    def force_resubscribe(self):
        """Force the websocket to resubscribe to all desired symbols.
        If no tick has been received in 30 seconds, tear down the dead socket
        so maybe_scan will build a fresh one next cycle."""
        if not self._desired_symbols:
            return
        now = time.time()
        # If we have a last_tick_time and it's been >30s, the socket is dead
        if self._last_tick_time > 0 and (now - self._last_tick_time) > 30:
            log.warning("[%s] WS watchdog: no tick in %.0fs — tearing down dead socket",
                        self.account_id, now - self._last_tick_time)
            self.stop_ws(keep_symbols=True)
            return
        if not self._ws:
            return
        syms = list(self._desired_symbols)
        try:
            self._ws.subscribe(symbols=syms, data_type='SymbolUpdate')
            log.info("[%s] WS watchdog: force resubscribed %d symbols", self.account_id, len(syms))
        except Exception as e:
            log.warning("[%s] WS watchdog resubscribe failed: %s — tearing down", self.account_id, e)
            self.stop_ws(keep_symbols=True)

    def _hard_reconnect(self):
        """Full TCP close + reopen of the Fyers WebSocket.

        Recovers from Fyers error -99 ("Please provide less than 5000 symbols"):
        server-side state accumulation on a still-open socket after ~24h, which
        neither the SDK's reconnect=True nor force_resubscribe() (subscribe on the
        SAME socket) can clear. Only a fresh TCP connection resets it. Rate-limited
        to one per WS_HARD_RECONNECT_COOLDOWN_SEC."""
        now = time.time()
        since = now - self._last_hard_reconnect_at
        if since < WS_HARD_RECONNECT_COOLDOWN_SEC:
            log.warning("[%s] WS hard reconnect skipped: cooldown (%.0fs of %ds)",
                        self.account_id, since, WS_HARD_RECONNECT_COOLDOWN_SEC)
            return
        self._last_hard_reconnect_at = now
        log.warning("[%s] WS hard reconnect initiated", self.account_id)
        if self._ws:
            try:
                self._ws.close_connection()
            except Exception as e:
                log.warning("[%s] WS close during hard reconnect failed: %s",
                            self.account_id, e)
        self._ws = None
        time.sleep(WS_HARD_RECONNECT_PAUSE_SEC)   # let Fyers release the stale state
        # start_ws() has its own 15s anti-flap cooldown; clear it so this
        # deliberate reconnect is never silently skipped.
        self._ws_start_cooldown_until = 0.0
        self.start_ws(list(self._desired_symbols), self._on_tick)
        self._consecutive_ws_errors = 0
        log.warning("[%s] WS hard reconnect complete", self.account_id)

    def _ws_run(self):
        # ROOT-CAUSE FIX for the connect→null→restart flap + thread leak:
        # the SDK's connect() and keep_running() BOTH return immediately (they spawn
        # background threads — run_forever / infy_loop / message / ping — and do not
        # block). The old code therefore hit `finally: self._ws = None` within ms, while
        # the connection was alive and ticking. maybe_scan then saw `_ws is None` and
        # restarted every poll, orphaning ~4 SDK threads per cycle (≈8 threads/min leak)
        # and churning the connection. Here we BLOCK while the SDK reports the socket
        # connected, so self._ws stays set and no spurious restart fires. On a real
        # drop, is_connected() flips false → we exit → maybe_scan does a clean reconnect.
        ws = self._ws
        try:
            ws.connect()
            ws.keep_running()
            while self._ws is ws:                     # exit if a restart replaced our socket
                try:
                    if not ws.is_connected():         # SDK truthy while __ws_object is open
                        break
                except Exception:
                    break
                time.sleep(1)
        except Exception as e:
            log.warning("[%s] WS thread exited: %s", self.account_id, e)
        finally:
            if self._ws is ws:                        # don't clobber a replacement socket
                self._ws = None

    def _ws_on_connect(self):
        # Fresh connect → clear the -99 error streak.
        self._consecutive_ws_errors = 0
        # Resubscribe the FULL desired set on every (re)connect, so an
        # auto-reconnect restores position-symbol ticks, not just the seed list.
        syms = list(self._desired_symbols)
        log.info("[%s] WS connected; (re)subscribing %d symbols",
                 self.account_id, len(syms))
        try:
            if syms:
                self._ws.subscribe(symbols=syms, data_type='SymbolUpdate')
        except Exception as e:
            log.error("[%s] WS subscribe failed: %s", self.account_id, e)

    def _ws_on_close(self, msg):
        log.info("[%s] WS closed: %s", self.account_id, msg)

    def _ws_on_error(self, msg):
        log.error("[%s] WS error: %s", self.account_id, msg)
        # Fyers -99 is server-side state corruption, not a socket drop: count a
        # streak and force a full close+reopen once it persists. Any other error
        # resets the streak and is left to the SDK's own reconnect handling.
        if isinstance(msg, dict) and msg.get('code') == WS_ERR_HARD_RECONNECT_CODE:
            self._consecutive_ws_errors += 1
            if self._consecutive_ws_errors >= WS_HARD_RECONNECT_ERROR_THRESHOLD:
                self._hard_reconnect()
        else:
            self._consecutive_ws_errors = 0

    def _ws_on_msg(self, msg):
        self._last_tick_time = time.time()
        if self._on_tick:
            try:
                self._on_tick(msg)
            except Exception as e:
                log.warning("[%s] on_tick raised: %s", self.account_id, e)

    def stop_ws(self, keep_symbols: bool = False):
        if self._ws:
            try:
                self._ws.close_connection()
            except Exception:
                pass
            self._ws = None
        if not keep_symbols:
            self._desired_symbols.clear()


# ── Legacy single-account singleton (used by strategy.py for data calls) ─────
_client: Optional[FyersClient] = None

def get_client() -> FyersClient:
    """Returns the authenticated data client from the pool, or a legacy singleton."""
    from .account_pool import get_pool
    auth = get_pool().get_data_client()
    if auth:
        return auth
    global _client
    if _client is None:
        _client = FyersClient()
    return _client

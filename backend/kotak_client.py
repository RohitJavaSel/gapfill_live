"""
KotakClient — order execution via the OFFICIAL Kotak Neo Trade API v2 SDK.

Architecture:
  • Fyers client → market data only (quotes, OHLCV history, WebSocket ticks)
  • Kotak client → order execution only (place, cancel, orderbook, positions)

Auth flow (fully headless, no SMS OTP) using neo_api_client.NeoAPI:
  client = NeoAPI(environment='prod', consumer_key=<token>, ...)
  client.totp_login(mobile_number, ucc, totp_code)   # → view token / sid
  client.totp_validate(mpin)                          # → trade token

Credentials (per account, in accounts.json):
  kotak_consumer_key  — the "Consumer Key" token from Kotak Neo →
                        invest tab → Trade API card → default application
  kotak_mobile        — registered mobile WITH country code (+91XXXXXXXXXX)
  kotak_ucc           — Unique Client Code (profile section)
  kotak_mpin          — Neo account MPIN
  kotak_totp_key      — TOTP secret registered in an authenticator app
                        (we generate the 6-digit code ourselves via pyotp)

Order-response normalisation (so trader.py is unchanged):
  id          ← nOrdNo
  status      ← 2 complete | 5 rejected/cancelled | 6 open/pending
  tradedPrice ← avgPrc
  symbol      ← trdSym

NOTE (Kotak docs):
  • Static-IP whitelisting is mandatory for order APIs — whitelist the server's
    IP in NEO app → More → Trade API. Login/data APIs are not IP-restricted.
  • Per SEBI, retail "MKT" orders are converted by Kotak to a protected limit;
    the order still appears and fills normally.
  • Rate limit: 10 orders/second.
"""
from __future__ import annotations

import logging
from typing import Optional

import pyotp
import urllib3.util.connection as urllib3_cn

from .instrument_master import get_instrument_master

# Force IPv4 for all requests made by the Kotak SDK.
# AWS Lightsail instances have IPv6 enabled, causing `requests` to connect to
# Kotak via the IPv6 address. Kotak IP whitelists only contain the IPv4 address,
# leading to 100008 unauthorized rejections.
urllib3_cn.HAS_IPV6 = False

log = logging.getLogger(__name__)

# Fyers status codes we normalise Kotak statuses into
_STATUS_FILLED    = 2
_STATUS_CANCELLED = 5
_STATUS_OPEN      = 6

# Fyers order-type codes → Kotak Neo order_type strings
_ORDER_TYPE_MAP = {2: 'MKT', 1: 'L', 4: 'SL-M', 3: 'SL'}


def _fyers_to_kotak_symbol(fyers_sym: str) -> str:
    """'NSE:SBIN-EQ' → 'SBIN-EQ' (Kotak trading symbol). Index passes through."""
    if fyers_sym.startswith("NSE:"):
        return fyers_sym[4:]
    return fyers_sym


class KotakClient:
    """Per-account Kotak Neo execution client backed by the official SDK."""

    def __init__(self, account_id: str):
        self.account_id     = account_id
        self._authenticated = False
        self._client = None      # neo_api_client.NeoAPI instance after login

    # ── Auth ──────────────────────────────────────────────────────────────────
    def is_authenticated(self) -> bool:
        return self._authenticated and self._client is not None

    def auto_login(self, credentials: dict) -> None:
        """Headless TOTP + MPIN login via the official Neo v2 SDK."""
        # Import here so the module loads even if the SDK isn't installed
        # (e.g. in unit tests, where _client is injected directly).
        from neo_api_client import NeoAPI

        consumer_key = (credentials.get('kotak_consumer_key')
                        or credentials.get('kotak_access_token') or '').strip()
        mobile   = credentials.get('kotak_mobile', '').strip()
        ucc      = credentials.get('kotak_ucc', '').strip()
        mpin     = credentials.get('kotak_mpin', '').strip()
        totp_key = credentials.get('kotak_totp_key', '').strip()

        if not all([consumer_key, mobile, ucc, mpin, totp_key]):
            raise ValueError(
                f"[{self.account_id}] Kotak credentials incomplete — need: "
                "kotak_consumer_key, kotak_mobile, kotak_ucc, kotak_mpin, "
                "kotak_totp_key")

        totp_code = pyotp.TOTP(totp_key).now()
        log.info("[%s] Kotak v2 login (TOTP=%s)…", self.account_id, totp_code)

        client = NeoAPI(environment='prod', access_token=None,
                        neo_fin_key=None, consumer_key=consumer_key)

        # Step 1 — TOTP login (generates the view token). Args are positional to
        # avoid a keyword mismatch (the SDK uses 'mobilenumber' in some versions).
        login_resp = client.totp_login(mobile, ucc, totp_code)
        if not _resp_ok(login_resp):
            raise RuntimeError(f"[{self.account_id}] Kotak totp_login failed: {login_resp}")

        # Step 2 — MPIN validate (generates the trade token).
        val_resp = client.totp_validate(mpin)
        if not _resp_ok(val_resp):
            raise RuntimeError(f"[{self.account_id}] Kotak totp_validate failed: {val_resp}")

        # ── serverId fallback ─────────────────────────────────────────────────
        # Kotak's Trade API login returns hsServerId="" — the correct value for
        # the ?sId= query param is the edit_sid (the trade session UUID).
        if not client.configuration.serverId:
            if client.configuration.edit_sid:
                client.configuration.serverId = client.configuration.edit_sid
                log.info("[%s] serverId was empty — using edit_sid as sId fallback",
                         self.account_id)
            else:
                log.warning("[%s] serverId AND edit_sid both empty — orders may fail",
                            self.account_id)

        self._client        = client
        self._authenticated = True
        log.info("[%s] Kotak authenticated (v2 SDK)", self.account_id)


    def logout(self):
        try:
            if self._client:
                self._client.logout()
        except Exception:
            pass
        self._authenticated = False
        self._client = None

    def get_limits(self) -> dict:
        if not self.is_authenticated():
            return {}
        try:
            resp = self._client.limits()
            _check_session(resp, self)
            return resp
        except Exception as e:
            log.error("[%s] get_limits failed: %s", self.account_id, e)
            return {}

    def get_positions(self) -> list:
        if not self.is_authenticated():
            return []
        try:
            resp = self._client.positions()
            _check_session(resp, self)
            if isinstance(resp, list):
                return resp
            return resp.get('data', []) if isinstance(resp, dict) else []
        except Exception as e:
            log.error("[%s] get_positions failed: %s", self.account_id, e)
            return []

    # ── Orders ──────────────────────────────────────────────────────────────
    def place_order(self, symbol: str, qty: int, side: int,
                    order_type: int, stop_price: float = 0,
                    limit_price: float = 0, tag: str = '') -> Optional[str]:
        """Place a MIS order. Returns Kotak order number (nOrdNo) or None."""
        if not self.is_authenticated():
            log.error("[%s] place_order: Kotak not authenticated", self.account_id)
            return None

        ot   = _ORDER_TYPE_MAP.get(order_type, 'L')
        ts   = _fyers_to_kotak_symbol(symbol)
        tt   = 'B' if side == 1 else 'S'
        # Defensive backstop: round to the symbol's true per-symbol tick (no-op if the
        # caller already rounded). Guards every broker-bound price against NSE error
        # 16283. direction='nearest'; directional stop rounding is applied upstream at
        # the trader's SL site where the position's long/short side is known.
        _im = get_instrument_master()
        if ot not in ('MKT', 'SL-M') and limit_price:
            limit_price = _im.round_to_tick(symbol, limit_price, "nearest")
        if ot in ('SL', 'SL-M') and stop_price:
            stop_price = _im.round_to_tick(symbol, stop_price, "nearest")
        price   = '0' if ot in ('MKT', 'SL-M') else "{:.2f}".format(round(limit_price, 2))
        trigger = "{:.2f}".format(round(stop_price, 2)) if ot in ('SL', 'SL-M') else '0'

        try:
            resp = self._client.place_order(
                exchange_segment   = 'nse_cm',
                product            = 'MIS',
                price              = price,
                order_type         = ot,
                quantity           = str(qty),
                validity           = 'DAY',
                trading_symbol     = ts,
                transaction_type   = tt,
                amo                = 'NO',
                disclosed_quantity = '0',
                market_protection  = '0',
                pf                 = 'N',
                trigger_price      = trigger,
                tag                = (tag or 'GFLT')[:20],
            )
            log.info("[%s] place_order %s qty=%d %s %s → %s",
                     self.account_id, ts, qty, tt, ot, resp)
            if not _check_session(resp, self):
                return None
            if _resp_ok(resp):
                oid = resp.get('nOrdNo') if isinstance(resp, dict) else None
                return str(oid) if oid else None
            log.error("[%s] place_order failed: %s", self.account_id, resp)
            return None
        except Exception as e:
            log.error("[%s] place_order exception: %s", self.account_id, e)
            return None

    def modify_order(self, order_id: str, symbol: str, qty: int, side: int,
                     order_type: int, stop_price: float = 0,
                     limit_price: float = 0) -> bool:
        if not self.is_authenticated():
            log.error("[%s] modify_order: Kotak not authenticated", self.account_id)
            return False

        ot   = _ORDER_TYPE_MAP.get(order_type, 'L')
        ts   = _fyers_to_kotak_symbol(symbol)
        tt   = 'B' if side == 1 else 'S'
        # Defensive backstop: round to the symbol's true per-symbol tick (no-op if the
        # caller already rounded). Guards every broker-bound price against NSE error
        # 16283. direction='nearest'; directional stop rounding is applied upstream at
        # the trader's SL site where the position's long/short side is known.
        _im = get_instrument_master()
        if ot not in ('MKT', 'SL-M') and limit_price:
            limit_price = _im.round_to_tick(symbol, limit_price, "nearest")
        if ot in ('SL', 'SL-M') and stop_price:
            stop_price = _im.round_to_tick(symbol, stop_price, "nearest")
        price   = '0' if ot in ('MKT', 'SL-M') else "{:.2f}".format(round(limit_price, 2))
        trigger = "{:.2f}".format(round(stop_price, 2)) if ot in ('SL', 'SL-M') else '0'

        try:
            resp = self._client.modify_order(
                order_id           = str(order_id),
                price              = price,
                quantity           = str(qty),
                order_type         = ot,
                validity           = 'DAY',
                trigger_price      = trigger,
            )
            ok = _resp_ok(resp)
            log.info("[%s] modify_order %s %s → limit=%s %s", self.account_id, ts, order_id, price, 'OK' if ok else resp)
            return ok
        except Exception as e:
            log.warning("[%s] modify_order exception: %s", self.account_id, e)
            return False

    def cancel_order(self, order_id: str) -> bool:
        if not self.is_authenticated():
            return False
        try:
            resp = self._client.cancel_order(order_id=str(order_id))
            ok = _resp_ok(resp)
            log.info("[%s] cancel_order %s → %s", self.account_id, order_id,
                     'OK' if ok else resp)
            return ok
        except Exception as e:
            log.warning("[%s] cancel_order exception: %s", self.account_id, e)
            return False

    def get_orderbook(self) -> list:
        """Return NORMALISED order dicts mirroring the fields trader.py reads:
        id ← nOrdNo, status ← 2/5/6, tradedPrice ← avgPrc, symbol ← trdSym."""
        if not self.is_authenticated():
            return []
        try:
            resp = self._client.order_report()
            if not _check_session(resp, self):
                return []
            raw = resp.get('data', []) if isinstance(resp, dict) else (
                resp if isinstance(resp, list) else [])
            normalised = []
            for o in raw:
                ord_st = (o.get('ordSt') or o.get('stat') or '').lower()
                if ord_st in ('complete', 'traded'):
                    status = _STATUS_FILLED
                elif ord_st in ('rejected', 'cancelled', 'canceled'):
                    status = _STATUS_CANCELLED
                else:
                    status = _STATUS_OPEN
                normalised.append({
                    'id':          str(o.get('nOrdNo', '')),
                    'status':      status,
                    'tradedPrice': float(o.get('avgPrc') or 0),
                    'filled_qty':  int(float(o.get('fldQty') or 0)),
                    'symbol':      o.get('trdSym', ''),
                    '_raw':        o,
                })
            return normalised
        except Exception as e:
            log.warning("[%s] get_orderbook failed: %s", self.account_id, e)
            return []

    def get_order_status(self, order_id: str) -> Optional[dict]:
        for o in self.get_orderbook():
            if o['id'] == str(order_id):
                return o
        return None

    def get_positions(self) -> list:
        if not self.is_authenticated():
            return []
        try:
            resp = self._client.positions()
            if isinstance(resp, list):
                return resp
            return resp.get('data', []) if isinstance(resp, dict) else []
        except Exception as e:
            log.warning("[%s] get_positions failed: %s", self.account_id, e)
            return []


# ── Response helpers ────────────────────────────────────────────────────────
def _resp_ok(resp) -> bool:
    """True if a Neo SDK response indicates success."""
    if not isinstance(resp, dict):
        return False
    if resp.get('stat') == 'Ok':
        return True
    if str(resp.get('stCode', '')) == '200':
        return True
    # totp_login/validate return {'data': {...,'status':'success'}}
    data = resp.get('data')
    if isinstance(data, dict) and data.get('status') == 'success':
        return True
    # A populated data payload with no explicit error is treated as success.
    if data and 'error' not in resp and 'errMsg' not in resp:
        return True
    return False


def _check_session(resp, client: 'KotakClient') -> bool:
    """Detect an expired Kotak session and flag for re-login."""
    if isinstance(resp, dict):
        st_code = str(resp.get('stCode', ''))
        stat = resp.get('stat', '')
        if (st_code in ('403', '100022') or
            stat in ('Not_Ok', 'error in neo-login-check-api')):
            log.warning("[%s] Kotak session expired — re-login required (stCode: %s, stat: %s)",
                        client.account_id, st_code, stat)
            client._authenticated = False
            return False
    return True

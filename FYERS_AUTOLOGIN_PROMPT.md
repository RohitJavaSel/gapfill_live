# Prompt: Add fully-automated (headless) Fyers API v3 login

> Paste everything below into a fresh Claude session (or give it to any dev). It is a
> complete, self-contained spec + working reference implementation for logging into the
> Fyers broker API **without a browser**, using only stored credentials. It reflects the
> current (2026) APIv3 endpoints and the two failure modes that bite everyone.

---

## What I want you to build

A function `get_fyers_access_token(...)` that performs a **fully automated, headless** login
to Fyers (Indian broker) API v3 using TOTP — no browser, no manual auth-code paste — and
returns a daily access token usable with the official `fyers-apiv3` SDK. It must support
**multiple accounts**, where each account has **its own Fyers app** (client_id + secret_key).

## Credentials each account needs

| Field | What it is | Where to get it |
|---|---|---|
| `username` | Fyers ID, e.g. `XA46423` | your login ID |
| `pin` | 4-digit login PIN | your Fyers login PIN |
| `totp_key` | **base32** TOTP secret | Fyers → My Account → Security → External 2FA → **Enable TOTP** → copy the *text* secret (not the QR) |
| `client_id` | app id, format `APPID-APPTYPE`, e.g. `MMFL93VTP7-100` | https://myapi.fyers.in → My Apps |
| `secret_key` | app **Secret Key** (plain alphanumeric) | same app page — **NOT** the TOTP key / app id |
| `redirect_uri` | must EXACTLY match the app's registered redirect, e.g. `http://127.0.0.1:8080/` | same app page |

Tokens are valid for the trading day → cache per-day and reuse; re-login next morning.

## The flow (5 steps)

Steps 1–3 hit the **v2 vagator** host (still live). Step 4 hits the **v3** host. Step 5 uses the official SDK.

1. **Send OTP** — `POST https://api-t2.fyers.in/vagator/v2/send_login_otp_v2`
   body `{"fy_id": base64(username), "app_id": "2"}` → returns `request_key`
2. **Verify OTP** — `POST https://api-t2.fyers.in/vagator/v2/verify_otp`
   body `{"request_key": <key>, "otp": <6-digit TOTP>}` → returns a new `request_key`
3. **Verify PIN** — `POST https://api-t2.fyers.in/vagator/v2/verify_pin_v2`
   body `{"request_key": <key>, "identity_type":"pin", "identifier": base64(pin)}`
   → returns `data.access_token` (a temporary bearer token)
4. **Generate auth_code** — `POST https://api-t1.fyers.in/api/v3/token`  ⚠️ **v3, not v2**
   headers: `authorization: Bearer <tmp_token>`, `content-type: application/json`
   body `{"fyers_id":username,"app_id":APP_ID,"redirect_uri":redirect_uri,"appType":APP_TYPE,`
   `"code_challenge":"","state":"sample","scope":"","nonce":"","response_type":"code","create_cookie":true}`
   where `APP_ID, APP_TYPE = client_id.rsplit('-', 1)` (e.g. `MMFL93VTP7`, `100`).
   Response is a 200/302/308 whose JSON `Url` (or `Location` header) contains `?auth_code=...` → parse it out.
5. **Exchange for access token** — official SDK:
   `SessionModel(client_id, secret_key, redirect_uri, response_type='code', grant_type='authorization_code')`,
   `.set_token(auth_code)`, `.generate_token()` → `access_token`.
   The SDK sends `appIdHash = sha256(f"{client_id}:{secret_key}")`.

## TOTP generation (RFC 6238 — no extra library needed)

base32-decode the key (uppercase + pad to a multiple of 8 with `=`), counter = `int(time()/30)`,
`HMAC-SHA1`, dynamic truncation, last 6 digits, zero-padded.

## ⚠️ The two failure modes that WILL happen (and the fixes)

1. **`410 ... deprecated endpoint ... migrate to APIv3`** at step 4
   → You used the old `https://api.fyers.in/api/v2/token`. Use **`https://api-t1.fyers.in/api/v3/token`**.
   (Steps 1–3 on `api-t2.fyers.in/vagator/v2/...` still work. If THEY start 410ing, the vagator
   host moved too — check the Fyers community + repos `tkanhe/fyers-api-access-token-v3`, `Tapanhaz/Fyers_Login`.)

2. **`{'code': -5, 'message': 'invalid app id hash'}`** at step 5
   → `sha256(client_id:secret_key)` doesn't match the app. Because step 4 succeeding already proves
   `client_id` + `redirect_uri` are correct, this is **always the `secret_key`**: wrong value pasted
   (e.g. the TOTP key or app id by mistake), partial copy, or the secret was regenerated on the dashboard.
   A real Fyers secret is **plain alphanumeric** — if it contains `_` or a mid-string `=`, you pasted the wrong thing.
   Also ensure `client_id` includes the `-100` suffix and `redirect_uri` matches the dashboard exactly.

## Notes

- Send a browser-like `User-Agent` header on steps 1–4 (the vagator endpoints reject empty UAs).
- These vagator endpoints are **undocumented/internal** — Fyers can change them; isolate them behind one function.
- Multi-account: instantiate one client per account, each carrying its **own** `client_id`/`secret_key`/`redirect_uri`.
- Dependencies: `requests`, `fyers-apiv3`. (TOTP is hand-rolled, so `pyotp` is optional.)

## Reference implementation (drop-in, project-agnostic)

```python
import base64, hashlib, hmac, struct, time, json
from urllib.parse import urlparse, parse_qs
import requests
from fyers_apiv3 import fyersModel

_HDRS = {
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/112.0.0.0 Safari/537.36"),
}

def _totp(secret: str, step: int = 30, digits: int = 6) -> str:
    key = base64.b32decode(secret.upper() + "=" * ((8 - len(secret) % 8) % 8))
    counter = struct.pack(">Q", int(time.time() / step))
    mac = hmac.new(key, counter, hashlib.sha1).digest()
    off = mac[-1] & 0x0F
    code = struct.unpack(">L", mac[off:off + 4])[0] & 0x7FFFFFFF
    return str(code)[-digits:].zfill(digits)

def get_fyers_access_token(username: str, pin: str, totp_key: str,
                           client_id: str, secret_key: str,
                           redirect_uri: str) -> str:
    """Headless Fyers API v3 login. Returns the daily access_token."""
    s = requests.Session(); s.headers.update(_HDRS)

    # 1) send OTP
    r = s.post("https://api-t2.fyers.in/vagator/v2/send_login_otp_v2",
               json={"fy_id": base64.b64encode(username.encode()).decode(), "app_id": "2"})
    r.raise_for_status(); req_key = r.json()["request_key"]

    # 2) verify TOTP
    r = s.post("https://api-t2.fyers.in/vagator/v2/verify_otp",
               json={"request_key": req_key, "otp": _totp(totp_key)})
    r.raise_for_status(); req_key = r.json()["request_key"]

    # 3) verify PIN -> temporary bearer token
    r = s.post("https://api-t2.fyers.in/vagator/v2/verify_pin_v2",
               json={"request_key": req_key, "identity_type": "pin",
                     "identifier": base64.b64encode(str(pin).encode()).decode()})
    r.raise_for_status(); tmp_token = r.json()["data"]["access_token"]

    # 4) generate auth_code  (APIv3 endpoint — NOT the deprecated v2 one)
    app_id, app_type = (client_id.rsplit("-", 1) if "-" in client_id
                        else (client_id[:-4], "100"))
    r = s.post("https://api-t1.fyers.in/api/v3/token",
               headers={**_HDRS, "authorization": f"Bearer {tmp_token}",
                        "content-type": "application/json; charset=UTF-8"},
               json={"fyers_id": username, "app_id": app_id, "redirect_uri": redirect_uri,
                     "appType": app_type, "code_challenge": "", "state": "sample",
                     "scope": "", "nonce": "", "response_type": "code", "create_cookie": True},
               allow_redirects=False)
    if r.status_code not in (200, 302, 308):
        raise RuntimeError(f"auth_code step failed [{r.status_code}]: {r.text}")
    url = (r.json().get("Url") if r.headers.get("content-type", "").startswith("application/json")
           else None) or r.headers.get("Location", "")
    auth_code = parse_qs(urlparse(url).query).get("auth_code", [None])[0]
    if not auth_code:
        raise RuntimeError(f"could not extract auth_code from: {url}")

    # 5) exchange auth_code for the access token via the official SDK
    session = fyersModel.SessionModel(
        client_id=client_id, secret_key=secret_key, redirect_uri=redirect_uri,
        response_type="code", grant_type="authorization_code")
    session.set_token(auth_code)
    resp = session.generate_token()
    if resp.get("s") != "ok" or "access_token" not in resp:
        # -5 'invalid app id hash' => secret_key is wrong/mismatched for this client_id
        raise RuntimeError(f"generate_token failed: {resp}")
    return resp["access_token"]


# --- usage ---
# token = get_fyers_access_token(
#     username="XA46423", pin="1234", totp_key="BASE32SECRET...",
#     client_id="MMFL93VTP7-100", secret_key="YOUR_APP_SECRET",
#     redirect_uri="http://127.0.0.1:8080/")
# fy = fyersModel.FyersModel(client_id="MMFL93VTP7-100", token=token, is_async=False, log_path="")
# print(fy.get_profile())
```

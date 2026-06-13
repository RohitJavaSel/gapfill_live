"""
AccountPool — simplified to a single-account setup reading directly from .env

This replaces the legacy multi-account JSON approach.
"""
from __future__ import annotations
import logging
from typing import Optional

from . import config
from .fyers_client import FyersClient
from .kotak_client import KotakClient

log = logging.getLogger(__name__)

class AccountPool:
    def __init__(self):
        # We only need one of each
        self.data_client = FyersClient(
            account_id="DEFAULT",
            client_id=config.FYERS_CLIENT_ID,
            secret_key=config.FYERS_SECRET_KEY,
            redirect_uri=config.FYERS_REDIRECT_URI
        )
        self.exec_client = KotakClient(account_id="DEFAULT")

    def get_data_client(self) -> Optional[FyersClient]:
        """Returns the Fyers client only if authenticated."""
        if self.data_client.is_authenticated():
            return self.data_client
        return None

    def get_execution_client(self) -> Optional[KotakClient]:
        """Returns the Kotak execution client only if authenticated."""
        if self.exec_client.is_authenticated():
            return self.exec_client
        return None

    def get_trading_accounts(self) -> list:
        """Returns a list of tuples: (username, KotakClient) for active trading accounts.
        Maintains compatibility with legacy multi-account codebase."""
        if self.exec_client.is_authenticated():
            return [("DEFAULT", self.exec_client)]
        return []

    def can_trade(self) -> bool:
        """True if BOTH Fyers data and Kotak execution are authenticated."""
        return self.get_data_client() is not None and self.get_execution_client() is not None

    def login_fyers(self) -> dict:
        """Headless auto-login for Fyers using .env credentials."""
        try:
            # Re-read from config so it picks up any os.environ changes
            creds = {
                'username': config.FYERS_USERNAME,
                'pin': config.FYERS_PIN,
                'totp_key': config.FYERS_TOTP_KEY
            }
            if not creds['username']:
                return {'error': 'FYERS_USERNAME is missing from .env'}
                
            self.data_client.auto_login(credentials=creds)
            profile = self.data_client.get_profile()
            name = profile.get('data', {}).get('name') or profile.get('name', 'User')
            log.info("Fyers login successful — %s", name)
            return {'ok': True, 'name': name}
        except Exception as e:
            log.error("Fyers login failed: %s", e)
            return {'error': str(e)}

    def login_kotak(self) -> dict:
        """Headless auto-login for Kotak using .env credentials."""
        try:
            creds = {
                'kotak_consumer_key': config.KOTAK_CONSUMER_KEY,
                'kotak_mobile': config.KOTAK_MOBILE,
                'kotak_ucc': config.KOTAK_UCC,
                'kotak_mpin': config.KOTAK_MPIN,
                'kotak_totp_key': config.KOTAK_TOTP_KEY
            }
            if not creds['kotak_mobile']:
                return {'error': 'KOTAK_MOBILE is missing from .env'}
                
            self.exec_client.auto_login(credentials=creds)
            log.info("Kotak login successful")
            return {'ok': True}
        except Exception as e:
            log.error("Kotak login failed: %s", e)
            return {'error': str(e)}

# ── Module-level singleton ────────────────────────────────────────────────────
_pool: Optional[AccountPool] = None

def get_pool() -> AccountPool:
    global _pool
    if _pool is None:
        _pool = AccountPool()
    return _pool

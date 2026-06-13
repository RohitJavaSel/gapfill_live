"""
Entry point for the Gap-Fill LIVE trader.

Usage:
    python run.py

The server starts on http://127.0.0.1:8001
Open in browser, click "Connect Fyers", then "Start Live Trading".

WARNING: This places REAL orders on your Fyers account using real money.
"""
import os
import uvicorn

from backend import config

if __name__ == '__main__':
    port = int(os.getenv('GFLT_PORT', '8001'))
    uvicorn.run(
        'backend.app:app',
        host=config.UI_HOST,  # 127.0.0.1 (tunnel) or 0.0.0.0 (Tailscale/LAN)
        port=port,            # Different port from paper trader (8000)
        reload=False,         # Never use reload=True with live trading
        log_level='info',
        ws='wsproto',         # Use wsproto (not the 'websockets' lib) — the Kotak
                              # SDK pins websockets==8.1 which is too old for
                              # uvicorn's default 'websockets' backend.
    )

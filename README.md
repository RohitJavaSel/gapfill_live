# Gap-Fill Live Trader 📈

An automated, high-frequency Python trading bot designed to trade the **Gap-Fill Strategy** on the Indian Stock Market (NSE). 

The bot is entirely headless, completely automating pre-market logins, historical data fetching, real-time WebSocket tick analysis, and limit-order execution across 221 highly liquid stocks simultaneously.

## 🚀 Key Features

*   **Fully Automated Pre-Market Workflow:** Wakes up every morning at `08:30 AM IST`, generates localized TOTP tokens from `.env` secrets, securely logs into both brokers via API, and pulls daily previous-close and ATR (Average True Range) data into its warehouse.
*   **Multi-Broker Integration:** 
    *   **Fyers API:** Handles all real-time market data (WebSockets) and historical End-of-Day fetching.
    *   **Kotak Neo API:** Handles all high-speed execution and order management.
*   **Gap-Fill Strategy:** Automatically identifies stocks that gap up/down at the 9:15 AM market open and executes trades in the direction of the gap closing.
*   **Dynamic Stop-Loss Tracking:** Uses ATR-based Stop Losses and aggressively pulls a trailing stop-loss (Watermark) behind the price to lock in profits.
*   **Adaptive Limit Chasers (Kotak Bypass):** Since Kotak brokers block `MARKET` orders for the MIS intraday segment, the bot features a built-in algorithmic chaser:
    *   **5s Entry Chaser:** Places a Limit order at the LTP and modifies the order every 5 seconds to chase the market price if unfilled.
    *   **10s Exit Chaser:** Same adaptive cancel-and-replace mechanism to ensure Stop Losses and Trailing SL exits execute reliably without getting stuck in the orderbook.
*   **Headless Web Dashboard:** Includes a local FastAPI web interface to track open positions, P&L, real-time trailing SL levels, and system health in real-time.

## ⚙️ How It Works

1.  **Scanning (9:15 AM):** Fyers WebSocket pushes real-time ticks for 221 stocks. The strategy compares the open price to yesterday's close.
2.  **Execution:** If a gap threshold is met, the Kotak Execution engine fires Limit Entry orders.
3.  **Lifecycle:** The bot monitors the position in-memory, updating highest/lowest watermark prices to move the Trailing SL. 
4.  **Exit:** If the market crosses the ATR Stop Loss or the Trailing SL, the bot fires the 10-second Exit Chaser to completely exit the position.

## 📚 Installation & Setup

Because this bot is designed to run 24/7 on AWS Lightsail, there are a number of specific steps required to correctly whitelist the server IPs with Kotak and safely run the background daemon.

**Please read the full setup documentation here:**
👉 [PROJECT_SETUP_GUIDE.md](./PROJECT_SETUP_GUIDE.md)

## ⚠️ Disclaimer

This software executes real trades and moves real money. It is provided as-is. Always run the bot in Paper Trading mode (`LIVE_TRADING = False` in `backend/config.py`) to verify behavior before committing real capital.

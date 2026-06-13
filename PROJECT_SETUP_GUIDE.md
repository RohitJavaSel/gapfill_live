# Gap-Fill Live Trader - Full Project Setup & Architecture Guide

This document provides a comprehensive, start-to-finish setup guide for the Gap-Fill Live Trader bot. It is designed to act as a complete reference for any developer or AI assistant (like Claude) to understand the system architecture, cloud deployment, and broker integrations.

## 1. System Architecture & Overview

The bot is a high-frequency Python FastAPI application designed to trade the "Gap-Fill" strategy automatically on the Indian Stock Market (NSE).

*   **Data Provider:** Fyers API (Provides historical daily data and real-time WebSocket ticks).
*   **Execution Provider:** Kotak Neo API (Executes buy/sell Limit orders).
*   **Stock Universe:** Scans 221 highly liquid stocks every morning. (Excludes 11 "Lethal" stocks hardcoded in `backend/universe.py` that do not support Kotak's 5x MIS leverage).
*   **Strategy Logic:** Look for stocks that gap up/down at the market open, and trade in the direction of the gap filling. Uses Average True Range (ATR) to calculate Stop Loss and trailing targets.
*   **Chaser Logic (Crucial):** Kotak blocks `MARKET` orders for the MIS segment. Therefore, the bot uses **Adaptive Limit Chasers** for both entries and exits.
    *   *Entry Chaser:* Places a Limit order at the LTP. Polls every 5 seconds; if the price moves and the order is still pending, it cancels and replaces the Limit order to match the new LTP.
    *   *Exit Chaser:* Places an exit Limit order at the LTP. Polls every 10 seconds; if the price moves, it modifies the Limit order to the new LTP until fully executed.

---

## 2. Environment Variables (`.env`)

The bot runs 100% headlessly without manual user intervention. It requires a `.env` file in the root directory containing credentials for both Fyers and Kotak.

Create a `.env` file based on `.env.example`:

```env
# ==========================================
# FYERS APP CREDENTIALS (DATA)
# ==========================================
FYERS_CLIENT_ID=your_fyers_app_id
FYERS_SECRET_KEY=your_fyers_secret
FYERS_REDIRECT_URI=http://127.0.0.1:8001/auth/callback

# FYERS LOGIN CREDENTIALS
FYERS_USERNAME=your_fyers_client_id
FYERS_PIN=your_4_digit_pin
FYERS_TOTP_KEY=your_base32_totp_secret

# ==========================================
# KOTAK LOGIN CREDENTIALS (EXECUTION)
# ==========================================
KOTAK_CONSUMER_KEY=your_kotak_consumer_key
KOTAK_MOBILE=+91XXXXXXXXXX
KOTAK_UCC=your_5_char_ucc
KOTAK_MPIN=your_6_digit_mpin
KOTAK_TOTP_KEY=your_base32_totp_secret

# ==========================================
# TRADING CONFIGURATION
# ==========================================
MARGIN_PER_STOCK=20000
LEVERAGE=5

# ==========================================
# DASHBOARD SECURITY
# ==========================================
GFLT_HOST=0.0.0.0
GFLT_PASSWORD=your_ui_password
GFLT_SECRET=your_jwt_secret
```

---

## 3. The Auto-Login & Refresh Loop

The bot runs a background loop (`_auto_login_loop` inside `backend/trader.py`) that strictly manages the pre-market sequence. 

At `08:30 AM IST` (defined by `AUTO_LOGIN_HHMM` in `config.py`), the bot automatically executes the following sequence:
1.  **Headless Login:** Reads the `.env` file to generate TOTP codes locally, logging into Fyers and Kotak via API.
2.  **Warehouse Refresh:** Once authenticated, it triggers `warehouse.run_daily()` to fetch the Previous Close and 14-period ATR for all 221 stocks using the Fyers API.
3.  **Arming:** The bot transitions to the `ARMED` state, waiting for the 9:15 AM market open to start analyzing ticks.

---

## 4. AWS Lightsail Deployment Setup

The bot is hosted on an **Ubuntu 22.04 LTS** instance on AWS Lightsail (Mumbai Region `ap-south-1` for lowest latency to NSE).

### Step 4.1: Instance & Networking Setup
1.  Launch a Lightsail instance ($10/mo 2GB RAM plan recommended).
2.  Attach a **Static IP** to the instance.
3.  **Firewall:** Only allow SSH (Port 22) from your local IP address. Do NOT expose port 8001 publicly.
4.  **Kotak Whitelisting:** Take the Static IP from AWS and whitelist it inside the Kotak Neo App (`Trade API -> Add IP`). *If you skip this, all trades will be silently rejected by Kotak.*

### Step 4.2: Uploading the Code
From your local machine, use `rsync` to upload the code to AWS securely via your `.pem` key:
```bash
rsync -avz -e "ssh -i your-key.pem -o StrictHostKeyChecking=no" --exclude '__pycache__' --exclude 'data/logs' --exclude '.git' ./ ubuntu@<STATIC_IP>:/home/ubuntu/gapfill/
```

### Step 4.3: Installing Dependencies on AWS
SSH into the AWS server:
```bash
sudo apt update && sudo apt -y upgrade
sudo apt -y install python3-venv python3-pip git
cd /home/ubuntu/gapfill
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```
*(Ensure you create and populate your `.env` file on the server at this stage).*

### Step 4.4: Creating the systemd Background Service
To keep the bot running 24/7 and auto-restarting on crashes, create a systemd service:

1. `sudo nano /etc/systemd/system/gapfill.service`
2. Paste the following:
```ini
[Unit]
Description=Gap-Fill Live Trader
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/home/ubuntu/gapfill
ExecStart=/home/ubuntu/gapfill/.venv/bin/python run.py
Restart=always
RestartSec=5
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
```
3. Enable and start the service:
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now gapfill
sudo systemctl status gapfill
```
*(To view live logs on AWS, use: `journalctl -u gapfill -f`)*

### Step 4.5: Secure UI Access (SSH Tunneling)
To view the bot's web dashboard securely without exposing it to the public internet, use an SSH tunnel from your local machine:
```bash
ssh -i your-key.pem -L 8001:localhost:8001 ubuntu@<STATIC_IP>
```
Then, open your local browser and navigate to `http://localhost:8001`.

---

## 5. Important Maintenance Notes for Claude/Developers

*   **State Management:** The bot saves open positions, order IDs, and Trailing SL watermarks in `data/live_state.json`. If a trade is manually exited on the Kotak app, the bot must be stopped and the JSON manually edited to prevent hanging exit Limit orders.
*   **Partial Scale-Outs:** Currently disabled (`SCALE_OUT_PCT = 0.0` in `config.py`). The bot holds 100% of the position until the Trailing SL is hit.
*   **Paper Trading Mode:** To dry-run the bot without risking real capital, change `LIVE_TRADING = True` to `LIVE_TRADING = False` in `backend/config.py`. The bot will pull live market data, calculate SLs, and print "pretend" executions in the logs.

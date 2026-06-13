# Deploying the Gap-Fill Live Trader on AWS Lightsail

A step-by-step checklist for running this FastAPI app on a single always-on
Lightsail instance with a fixed (static) IP that you whitelist with Kotak.

> ⚠️ This moves real money. Before going live, address the safety gaps noted at
> the end (software-only stop-loss, exit-order retry, WS resubscribe, no tests).
> Run it with `LIVE_TRADING = False` / tiny size first.

---

## 0. Decide region and plan

- **Region:** `ap-south-1` (Mumbai) — lowest latency to Fyers/Kotak/NSE.
- **OS:** Ubuntu 22.04 LTS (blueprint: "OS Only → Ubuntu").
- **Plan:** pick one **with a public IPv4** (the $3.50/mo IPv6-only plan won't
  work for Kotak IP whitelisting). The **$5/mo** plan (512 MB) is the minimum;
  **$10/mo (2 GB RAM)** is a safer choice — the Fyers SDK + WebSocket + scanning
  221 symbols is light on CPU but benefits from the extra RAM headroom.
- Note: Mumbai includes **half** the data-transfer allowance of US regions for
  the same price (e.g. 1.5 TB vs 3 TB on the $12 plan). This app's traffic is
  tiny, so it won't matter.

---

## 1. Create the instance

1. Lightsail console → **Create instance**.
2. Region: **Mumbai (ap-south-1)**.
3. Blueprint: **OS Only → Ubuntu 22.04 LTS**.
4. Choose your plan (≥ 1–2 GB RAM recommended).
5. Name it e.g. `gapfill-trader`, then **Create instance**.

---

## 2. Attach a static IP

1. Instance page → **Networking** tab → **Attach static IP** (or
   *Networking → IPv4 firewall → Create static IP*).
2. Name it `gapfill-ip` and attach it to the instance.
3. **This is the IP you whitelist with Kotak.** It survives reboots/stop-starts.
4. Cost: free while attached to a running instance; ~$3.60/mo only if left
   unattached. Keep it attached.

---

## 3. Lock down the firewall (do NOT expose the trading UI)

The app listens on port **8001**. Never open that to the internet — there's no
login on the control panel.

1. **Networking → IPv4 Firewall**: keep **SSH (22)** only, and restrict it to
   *your* IP (set "Restrict to IP address" → your home/office IP).
2. **Remove** the default HTTP (80) rule if present. **Do not add 8001.**
3. You'll reach the UI through an SSH tunnel (Step 8), so nothing needs to be
   public.

---

## 4. Connect and install dependencies

SSH in (use the browser SSH button, or your key):

```bash
sudo apt update && sudo apt -y upgrade
sudo apt -y install python3-venv python3-pip git
```

Upload the project (from your laptop) — e.g. with scp or rsync:

```bash
# run on your laptop, using the Lightsail key
rsync -avz --exclude '__pycache__' --exclude 'data/logs' \
  "Gapfill live/" ubuntu@<STATIC_IP>:/home/ubuntu/gapfill/
```

Then on the server:

```bash
cd /home/ubuntu/gapfill
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

---

## 5. Secrets — get them off plaintext JSON

`data/accounts.json` currently holds your PIN, TOTP key and Fyers secret in
cleartext. At minimum:

```bash
chmod 600 data/accounts.json
```

Better: create a `.env` (the app already loads it via `config.py`) and keep the
shared Fyers app creds there. Make sure `accounts.json` and `.env` are **never**
committed to git or baked into a snapshot:

```bash
# .gitignore
data/accounts.json
data/tokens/
.env
```

For a stronger setup, store secrets in **AWS Secrets Manager** and load them at
startup — ask me and I'll wire it in.

---

## 6. Populate the warehouse (after a successful login)

The strategy reads ATR/prev-close from `data/warehouse/`. Once you've logged in
through the UI at least once, run:

```bash
source .venv/bin/activate
python fetch_history.py
```

Schedule it nightly (after 15:40 IST → 10:10 UTC) with cron:

```bash
crontab -e
# fetch 5m bars every weekday at 10:15 UTC (15:45 IST)
15 10 * * 1-5 cd /home/ubuntu/gapfill && /home/ubuntu/gapfill/.venv/bin/python fetch_history.py >> data/logs/fetch.log 2>&1
```

---

## 7. Run it as a service (auto-restart on crash/reboot)

Create `/etc/systemd/system/gapfill.service`:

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

Enable and start:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now gapfill
sudo systemctl status gapfill
journalctl -u gapfill -f      # live logs
```

> `Restart=always` brings the process back after a crash, but note: while it's
> down, open positions have **no stop-loss** (it's software-only). That's a
> design gap, not something systemd fixes.

---

## 8. Access the UI securely (SSH tunnel)

From your laptop:

```bash
ssh -i your-key.pem -L 8001:localhost:8001 ubuntu@<STATIC_IP>
```

Then open **http://localhost:8001** in your browser. Traffic goes over SSH; the
port is never exposed publicly.

---

## 9. Whitelist the IP with Kotak

In the **Kotak Neo app → More → Trade API → Add IP**, add your Lightsail
**static IP**. Without this, all order placement (place/modify/cancel) is
rejected — login, quotes and data still work, so it can look "connected" while
nothing actually trades.

---

## 10. Keep it running during market hours

- Indian market: 09:15–15:30 IST = **03:45–10:00 UTC**. The instance must be up
  through then (Lightsail instances run 24/7 by default — just don't stop it).
- Use **one** instance only. The trader keeps state in memory + local JSON;
  running two instances would place **duplicate orders**.
- Lightsail instance storage is persistent (not ephemeral), so `live_state.json`
  and tokens survive reboots. Take periodic **snapshots** as backup.

---

## Before you trust it with real capital

These are unaddressed in the current code:

1. **Stop-loss is software-only** — no broker-side SL/GTT backstop. Process down
   or WS dropped = unprotected positions.
2. **WS reconnect drops position symbols** — after a reconnect only NIFTY is
   resubscribed, so trailing SL silently stops updating.
3. **Failed exit orders aren't retried** — a rejected exit leaves a position open.
4. **No broker reconciliation on restart**, **partial fills ignored**,
   **non-atomic state writes**, **no holiday calendar**, **no tests**.

Recommended: deploy with `LIVE_TRADING = False` (or 1-share sizing) and watch it
for a few sessions before enabling real size.

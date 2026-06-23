# GapFill Unify — Tier 1 + Tier 2 change spec (for Arijit convergence)

**Source of truth:** commit `983f201` on `RohitJavaSel/gapfill_live` branch `lightsail-paper-deploy-2026-06-20` (built on `eab40d1`). Two files changed: `backend/config.py`, `backend/strategy.py`. **`main.py` untouched.** Local Paper trader is the *reference* — it was already quote-primary, which is what proved this is the correct convention.

Arijit is on `797b588` (warehouse-primary prev_close, no ₹300 cap). Apply equivalently. A `git cherry-pick 983f201` may conflict with the PR-1..4 changes to `strategy.py`; if so, apply the spec below by hand.

---

## Tier 1 — prev_close source (fixes the gap-sign divergence; unifies picks)

**Why:** today (2026-06-23) Lightsail used the **warehouse 5-min last bar** as prev_close, which was *stale* for TECHM/RELIANCE/INFY (last bar Fri 06-19; Mon 06-22 never downloaded). TECHM warehouse 1414.0 → gap **+0.934% → SHORT** (wrong). The Fyers quote's `prev_close_price` = **1435.2** (the real Mon 06-22 close) → gap **−0.557% → LONG** (correct; matches Paper + your instance). Root cause: warehouse-primary trusts a possibly-stale bar.

**New logic (replaces `prev_close = wh_pc or q.get('prev_close_price')`):**
```
q_pc    = quote['prev_close_price'] (or 'pc')
tt      = quote['tt']                        # last-trade epoch (Fyers v3 quote field)
q_fresh = tt and (now_epoch - tt) <= QUOTE_FRESH_SECS        # config: 5s
wh_pc, wh_date = warehouse_last_5m_close_and_date(symbol)
wh_fresh = wh_pc>0 and wh_date == prior_trading_day(today)   # weekends+NSE_HOLIDAYS aware
if q_pc>0 and q_fresh:      prev_close = q_pc        # PRIMARY: fresh quote
elif wh_fresh:             prev_close = wh_pc        # fallback: warehouse IF prior trading day
else:                      skip symbol (stale_data)  # never trade on a stale baseline
```
Supporting changes:
- `_prev_close_from_warehouse()` now returns **(close, date)** (was: close) so freshness is checkable.
- New `_prior_trading_day(d)` — most recent weekday-and-not-NSE_HOLIDAY before `d`.
- New skip bucket `stale_data` in the scan summary (visibility into how many symbols are dropped for no-fresh-baseline).
- The old "open within 20% of warehouse close" sanity check now compares open vs the **chosen** `prev_close`.
- New config: `QUOTE_FRESH_SECS = 5`.

**Validation:** unit test confirms warehouse 1414.0 → SHORT, quote 1435.2 → LONG (in-band), i.e. the flip.

---

## Tier 2 — per-trade ₹300 hard loss cap (risk reduction)

**Spec:** init SL distance = **tighter of 4×ATR or the move at which unrealized P&L = −₹300** (`RUPEE_SL_CAP / qty`). Replaces the old `min(1% of price, 4×ATR)` cap.

**Change (in the pick-hydration loop):** compute `qty` *before* the SL, then:
```
atr_dist    = INIT_ATR_MULT * atr            # 4×ATR
rupee_dist  = RUPEE_SL_CAP / qty             # config RUPEE_SL_CAP = 300
sl_distance = min(atr_dist, rupee_dist)
# effective_atr = sl_distance / INIT_ATR_MULT  (unchanged — keeps the trail proportional to the capped distance)
init_sl = entry ∓ sl_distance
```
New config: `RUPEE_SL_CAP = 300`.

**Worked example:** entry 1427.2, qty 70 (₹1L/entry), ATR 3.57 → 4×ATR = ₹14.28, ₹300/70 = ₹4.286 → **cap binds at ₹4.286 (0.30% of entry)**, max loss = 70 × 4.286 = **₹300/trade**. Because position size is fixed at ~₹1L, the ₹300 cap ≈ a 0.30% stop — materially tighter than the old 1%, so expect **more frequent small stop-outs** (intended risk reduction).

---

## Apply / deploy
1. `git fetch` the fork, diff `983f201^..983f201 -- backend/config.py backend/strategy.py`, apply the two changes (cherry-pick or by hand).
2. Add `QUOTE_FRESH_SECS=5` and `RUPEE_SL_CAP=300` to `config.py`.
3. Confirm `tt` is present in your Fyers quote dict (it is in v3 `quotes()` `v` payload).
4. Restart before 09:15 so the daily run picks it up. Spot-check the first scan log for `stale_data` skips and `Rs300 SL cap binds` lines.

## Deferred (not in this commit) — to converge later
- **Tier 3** Kotak partial-fill modify-and-cancel (≤60s, ±0.5% limit modify, keep the filled partial). *No effect in paper mode* (shim fills fully) — live-execution only.
- **Tier 4** record Kotak fill price as the official entry + log the Fyers signal-time tick for slippage analysis (data-recording only).

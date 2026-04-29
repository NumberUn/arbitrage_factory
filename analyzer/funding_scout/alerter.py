"""
Watchlist alerter for the funding scout (T-078).

After each poll cycle, look up the latest `funding_rates_live` row for both
legs of every watchlist combo, compute the annualized net spread (sign
convention from T-073), and fire a Telegram alert if:

  spread_apr >= FUNDING_SCOUT_ALERT_THRESHOLD_APR   (default 0.30 = 30%)
  AND last alert for this combo's `label` was > 4h ago

Cooldown state is kept in-memory per process. The scout container restarts via
`unless-stopped`; the worst case after a crash is one duplicate alert per
combo, which is acceptable (5 combos × 1 = 5 alerts max). If we later need
durable cooldown, store last_alert_ts in Redis or Postgres.

Sign convention (preserved from T-073, see funding_research/README.md):
  - Long with funding > 0 PAYS, collects -funding.
  - Short with funding > 0 RECEIVES, collects +funding.
  - net_per_period[long A, short B] = -funding_A + funding_B.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional

import requests

log = logging.getLogger("funding_scout.alerter")

# Hardcoded watchlist (initial — top combos from T-073 + T-076 historical).
WATCHLIST: list[dict] = [
    {"long_exch": "dydx",        "short_exch": "bitmex", "symbol": "ETH", "label": "dydx-bitmex-eth"},
    {"long_exch": "hyperliquid", "short_exch": "bitmex", "symbol": "POL", "label": "hyperliquid-bitmex-pol"},
    {"long_exch": "hyperliquid", "short_exch": "bingx",  "symbol": "OP",  "label": "hyperliquid-bingx-op"},
    {"long_exch": "hyperliquid", "short_exch": "bingx",  "symbol": "POL", "label": "hyperliquid-bingx-pol"},
    {"long_exch": "hyperliquid", "short_exch": "bingx",  "symbol": "SEI", "label": "hyperliquid-bingx-sei"},
]

ALERT_THRESHOLD_APR = float(os.environ.get("FUNDING_SCOUT_ALERT_THRESHOLD_APR", "0.30"))
COOLDOWN_S = 4 * 3600

# Latest poll cannot be older than this — otherwise the data is stale and we
# skip the combo rather than alerting on dead inputs.
MAX_POLL_AGE_S = 300

_last_alert_ts: dict[str, float] = {}     # label -> monotonic seconds


def _resolve_chat_id() -> str:
    """Pick the first non-empty chat-id env. Funding-dedicated chat wins."""
    for var in ("TELEGRAM_FUNDING_CHAT_ID", "TELEGRAM_TRADE_CHAT_ID", "TELEGRAM_CHAT_ID"):
        v = os.environ.get(var, "").strip()
        if v:
            return v
    return ""


# Warn once at import time if no chat-id is configured. Alerts will be skipped.
if not _resolve_chat_id():
    log.warning("Telegram chat id not configured (set TELEGRAM_FUNDING_CHAT_ID, "
                "TELEGRAM_TRADE_CHAT_ID, or TELEGRAM_CHAT_ID); alerts will be skipped")


def annualized(rate: float, interval_hours: int) -> float:
    return rate * (24.0 / interval_hours) * 365.0


def _latest_poll(conn, exchange: str, symbol: str) -> Optional[dict]:
    """Return the most recent funding_rates_live row for (exchange, symbol)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT polled_at, current_rate, interval_hours, mark_price
            FROM funding_rates_live
            WHERE exchange = %s AND symbol = %s
            ORDER BY polled_at DESC
            LIMIT 1
            """,
            (exchange, symbol),
        )
        row = cur.fetchone()
    if row is None:
        return None
    return {
        "polled_at": row[0],
        "current_rate": float(row[1]),
        "interval_hours": int(row[2]),
        "mark_price": float(row[3]) if row[3] is not None else None,
    }


def _send_telegram(text: str) -> None:
    bot_token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    chat_id = _resolve_chat_id()
    if not bot_token or not chat_id:
        log.warning("Telegram not configured, skipping alert")
        return
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{bot_token}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=10,
        )
        r.raise_for_status()
        log.info("Telegram alert sent")
    except Exception as e:
        log.error(f"Telegram alert failed: {e}")


def _format_alert(combo: dict, long_row: dict, short_row: dict, spread_apr: float) -> str:
    long_pct = long_row["current_rate"] * 100
    short_pct = short_row["current_rate"] * 100
    last_poll = max(long_row["polled_at"], short_row["polled_at"]).astimezone(timezone.utc)
    return (
        f"\U0001F3AF Funding spread alert\n"
        f"Combo: <b>{combo['label']}</b>\n"
        f"Long {combo['long_exch']} @ {long_pct:.4f}% / {long_row['interval_hours']}h\n"
        f"Short {combo['short_exch']} @ {short_pct:.4f}% / {short_row['interval_hours']}h\n"
        f"Annualized net spread: <b>{spread_apr*100:.2f}%</b>\n"
        f"Mark prices: long={long_row['mark_price']}, short={short_row['mark_price']}\n"
        f"Last poll: {last_poll.strftime('%Y-%m-%d %H:%M:%S')} UTC"
    )


def run_alerts(conn) -> None:
    """Inspect the latest polls for every watchlist combo, fire alerts as needed."""
    now_mono = time.monotonic()
    now_utc = datetime.now(tz=timezone.utc)
    for combo in WATCHLIST:
        long_row = _latest_poll(conn, combo["long_exch"], combo["symbol"])
        short_row = _latest_poll(conn, combo["short_exch"], combo["symbol"])
        if long_row is None or short_row is None:
            continue
        # Reject stale data so we don't alert on hours-old polls.
        long_age = (now_utc - long_row["polled_at"]).total_seconds()
        short_age = (now_utc - short_row["polled_at"]).total_seconds()
        if long_age > MAX_POLL_AGE_S or short_age > MAX_POLL_AGE_S:
            log.info(f"  {combo['label']}: stale poll (long={long_age:.0f}s, short={short_age:.0f}s) — skipping")
            continue

        spread_apr = (
            annualized(-long_row["current_rate"], long_row["interval_hours"])
            + annualized(short_row["current_rate"], short_row["interval_hours"])
        )

        if spread_apr < ALERT_THRESHOLD_APR:
            continue

        last_ts = _last_alert_ts.get(combo["label"], 0.0)
        if now_mono - last_ts < COOLDOWN_S:
            log.info(f"  {combo['label']}: spread {spread_apr*100:.2f}% but in cooldown")
            continue

        msg = _format_alert(combo, long_row, short_row, spread_apr)
        log.info(f"  ALERT {combo['label']}: spread {spread_apr*100:.2f}%")
        _send_telegram(msg)
        _last_alert_ts[combo["label"]] = now_mono

"""
Telegram notification module.
Sends daily arb reports and handles /commands.
"""

import os
import logging
import requests

log = logging.getLogger("telegram")

BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

API_URL = f"https://api.telegram.org/bot{BOT_TOKEN}"


def send_message(text: str, parse_mode: str = "HTML"):
    """Send a message via Telegram Bot API."""
    if not BOT_TOKEN or not CHAT_ID:
        log.warning("Telegram not configured, skipping notification")
        return

    try:
        resp = requests.post(
            f"{API_URL}/sendMessage",
            json={
                "chat_id": CHAT_ID,
                "text": text,
                "parse_mode": parse_mode,
                "disable_web_page_preview": True,
            },
            timeout=10,
        )
        resp.raise_for_status()
        log.info("Telegram message sent")
    except Exception as e:
        log.error(f"Failed to send Telegram message: {e}")


def send_telegram_report(report_date, bidirectional_results: list):
    """Format and send daily arb report to Telegram."""

    if not bidirectional_results:
        msg = (
            f"📊 <b>Арбитраж-отчёт за {report_date}</b>\n\n"
            f"Двусторонних арбитражных пар не найдено.\n"
            f"Парсеры работают, данные собираются."
        )
        send_message(msg)
        return

    lines = [f"📊 <b>Арбитраж-отчёт за {report_date}</b>\n"]
    lines.append(f"Найдено <b>{len(bidirectional_results)}</b> двусторонних пар:\n")

    for i, r in enumerate(bidirectional_results, 1):
        lines.append(
            f"<b>{i}. {r['pair']}</b> | "
            f"{r['exchange_a_name']} ↔ {r['exchange_b_name']}\n"
            f"   A→B: <code>{r['net_spread_ab_bps']:.2f} bps</code> "
            f"({r['spread_ab_count']}x за день)\n"
            f"   B→A: <code>{r['net_spread_ba_bps']:.2f} bps</code> "
            f"({r['spread_ba_count']}x за день)\n"
            f"   Комиссии: {r['total_fees_bps']:.1f} bps | "
            f"Глубина: ${r['avg_depth_a_usd']:,.0f} / ${r['avg_depth_b_usd']:,.0f}\n"
        )

    msg = "\n".join(lines)

    # Telegram message limit is 4096 chars
    if len(msg) > 4000:
        # Truncate and add note
        msg = msg[:3950] + "\n\n... <i>отчёт обрезан, полная версия в БД</i>"

    send_message(msg)

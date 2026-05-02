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


def send_telegram_report(report_date, bidirectional_results: list, round_trip_results: list = None):
    """Format and send daily arb report to Telegram."""
    if round_trip_results is None:
        round_trip_results = []

    if not bidirectional_results and not round_trip_results:
        msg = (
            f"📊 <b>Арбитраж-отчёт за {report_date}</b>\n\n"
            f"Арбитражных пар не найдено (ни двусторонних, ни round-trip).\n"
            f"Парсеры работают, данные собираются."
        )
        send_message(msg)
        return

    lines = [f"📊 <b>Арбитраж-отчёт за {report_date}</b>\n"]

    # Section 1: Bidirectional (both directions net > 0)
    if bidirectional_results:
        lines.append(f"<b>═══ ДВУСТОРОННИЕ ({len(bidirectional_results)}) ═══</b>\n")
        for i, r in enumerate(bidirectional_results, 1):
            lines.append(
                f"<b>{i}. {r['pair']}</b> | "
                f"{r['exchange_a_name']} ↔ {r['exchange_b_name']}\n"
                f"   A→B: <code>{r['net_spread_ab_bps']:.2f} bps</code> "
                f"({r['spread_ab_count']}x)\n"
                f"   B→A: <code>{r['net_spread_ba_bps']:.2f} bps</code> "
                f"({r['spread_ba_count']}x)\n"
                f"   Комиссии: {r['total_fees_bps']:.1f} bps | "
                f"Глубина: ${r['avg_depth_a_usd']:,.0f} / ${r['avg_depth_b_usd']:,.0f}\n"
            )
    else:
        lines.append("Двусторонних пар: 0\n")

    # Section 2: Round-trip (one leg strong, reverse weak/negative, total > 0)
    if round_trip_results:
        lines.append(f"\n<b>═══ ROUND-TRIP ({len(round_trip_results)}) ═══</b>")
        lines.append("<i>Сильная нога покрывает слабую/убыточную обратную</i>\n")

        # Sort by best round-trip net
        round_trip_results.sort(
            key=lambda r: max(r.get("round_trip_ab_net_bps", 0), r.get("round_trip_ba_net_bps", 0)),
            reverse=True,
        )

        for i, r in enumerate(round_trip_results[:10], 1):
            rt_ab = r.get("round_trip_ab_net_bps", 0)
            rt_ba = r.get("round_trip_ba_net_bps", 0)

            if rt_ab >= rt_ba:
                # AB leads
                fwd_label = f"{r['exchange_a_name']}→{r['exchange_b_name']}"
                fwd_net = r["net_spread_ab_bps"]
                rev_net = (r.get("avg_reverse_leg_ab") or 0) - r["total_fees_bps"]
                rt_net = rt_ab
                count = r.get("round_trip_ab_count", 0)
            else:
                # BA leads
                fwd_label = f"{r['exchange_b_name']}→{r['exchange_a_name']}"
                fwd_net = r["net_spread_ba_bps"]
                rev_net = (r.get("avg_reverse_leg_ba") or 0) - r["total_fees_bps"]
                rt_net = rt_ba
                count = r.get("round_trip_ba_count", 0)

            lines.append(
                f"<b>{i}. {r['pair']}</b> | {fwd_label}\n"
                f"   RT net: <code>{rt_net:+.2f} bps</code> "
                f"(fwd: {fwd_net:+.1f}, rev: {rev_net:+.1f}) | {count}x\n"
            )

    lines.append("\n<i>⚠ Фильтр: bid&lt;ask + outlier cap 500bps</i>")

    msg = "\n".join(lines)

    # Telegram message limit is 4096 chars
    if len(msg) > 4000:
        msg = msg[:3950] + "\n\n... <i>отчёт обрезан, полная версия в БД</i>"

    send_message(msg)

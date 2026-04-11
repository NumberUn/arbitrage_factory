"""
Telegram Bot — Command Interface
Handles interactive commands for monitoring and control.

Commands:
  /start, /help  — show available commands
  /status        — parser health for all exchanges
  /report        — last daily arb report
  /exchanges     — list of tracked exchanges with scores
  /latency       — internal latency stats per exchange
  /ping          — heartbeat check
"""

import os
import json
import logging
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
import redis
from telegram import Update
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("tg-bot")

BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
DB_URL = os.environ["DATABASE_URL"]
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")


def get_db():
    return psycopg2.connect(DB_URL)


def get_redis():
    return redis.from_url(REDIS_URL, decode_responses=True)


def authorized(func):
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        if str(update.effective_chat.id) != CHAT_ID:
            await update.message.reply_text("⛔ Unauthorized")
            return
        return await func(update, context)
    return wrapper


@authorized
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = (
        "🤖 <b>Arb Scout Bot</b>\n\n"
        "/status — здоровье парсеров\n"
        "/report — последний арб-отчёт\n"
        "/exchanges — список бирж\n"
        "/latency — статистика задержек\n"
        "/ping — проверка связи"
    )
    await update.message.reply_text(msg, parse_mode="HTML")


@authorized
async def cmd_ping(update: Update, context: ContextTypes.DEFAULT_TYPE):
    now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    await update.message.reply_text(f"🏓 Pong! Server time: {now}")


@authorized
async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        r = get_redis()
        conn = get_db()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT id, name FROM exchanges WHERE status = 'active' ORDER BY name")
            exchanges = cur.fetchall()
        conn.close()

        if not exchanges:
            await update.message.reply_text("📭 Нет активных бирж")
            return

        icons = {"ok": "🟢", "slow": "🟡", "error": "🟠", "dead": "🔴"}
        lines = ["📡 <b>Статус парсеров</b>\n"]

        for exch in exchanges:
            raw = r.get(f"health:{exch['id']}")
            if not raw:
                lines.append(f"⚪ <b>{exch['name']}</b> — нет данных")
                continue
            d = json.loads(raw)
            lines.append(
                f"{icons.get(d['status'], '⚪')} <b>{exch['name']}</b>\n"
                f"   {d['avg_latency_us']}μs | {d['msg_per_sec']:.1f} msg/s | "
                f"err: {d['errors']} | up: {d['uptime_pct']:.1f}%"
            )

        await update.message.reply_text("\n".join(lines), parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")


@authorized
async def cmd_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        conn = get_db()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT r.report_date, ea.name AS exa, eb.name AS exb, r.pair,
                       r.net_spread_ab_bps, r.spread_ab_count,
                       r.net_spread_ba_bps, r.spread_ba_count,
                       r.avg_depth_a_usd, r.avg_depth_b_usd, r.bidirectional
                FROM arb_reports r
                JOIN exchanges ea ON ea.id = r.exchange_a_id
                JOIN exchanges eb ON eb.id = r.exchange_b_id
                WHERE r.report_date = (SELECT MAX(report_date) FROM arb_reports)
                ORDER BY r.bidirectional DESC, r.net_spread_ab_bps DESC
                LIMIT 15
            """)
            rows = cur.fetchall()
        conn.close()

        if not rows:
            await update.message.reply_text("📭 Отчётов пока нет")
            return

        bidir = [r for r in rows if r["bidirectional"]]
        lines = [f"📊 <b>Отчёт за {rows[0]['report_date']}</b>\n"]

        if bidir:
            lines.append(f"✅ <b>{len(bidir)} двусторонних:</b>\n")
            for i, r in enumerate(bidir, 1):
                lines.append(
                    f"<b>{i}. {r['pair']}</b> | {r['exa']} ↔ {r['exb']}\n"
                    f"   A→B: {r['net_spread_ab_bps']:.1f}bps ({r['spread_ab_count']}x)\n"
                    f"   B→A: {r['net_spread_ba_bps']:.1f}bps ({r['spread_ba_count']}x)\n"
                    f"   Глубина: ${r['avg_depth_a_usd']:,.0f} / ${r['avg_depth_b_usd']:,.0f}"
                )
        else:
            lines.append("❌ Двусторонних пар не найдено")

        await update.message.reply_text("\n".join(lines), parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")


@authorized
async def cmd_exchanges(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        conn = get_db()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT name, type, reputation_score, status, taker_fee_bps,
                       daily_volume_usd, eu_accessible
                FROM exchanges ORDER BY reputation_score DESC NULLS LAST
            """)
            rows = cur.fetchall()
        conn.close()

        if not rows:
            await update.message.reply_text("📭 Бирж нет")
            return

        icons = {"active": "🟢", "approved": "🔵", "scouted": "🟡",
                 "candidate": "⚪", "disabled": "🔴"}

        lines = [f"🏦 <b>Биржи ({len(rows)})</b>\n"]
        for r in rows:
            s = r["reputation_score"] or 0
            stars = "⭐" * s + "☆" * (5 - s)
            vol = f"${r['daily_volume_usd']:,.0f}" if r["daily_volume_usd"] else "?"
            eu = "🇪🇺" if r["eu_accessible"] else "🚫"
            lines.append(
                f"{icons.get(r['status'], '⚪')} <b>{r['name']}</b> {r['type']}\n"
                f"   {stars} | {r['taker_fee_bps'] or '?'}bps | {vol} | {eu}"
            )

        msg = "\n".join(lines)
        if len(msg) > 4000:
            msg = msg[:3950] + "\n..."
        await update.message.reply_text(msg, parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")


@authorized
async def cmd_latency(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        conn = get_db()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT e.name, oh.avg_internal_latency, oh.alert_count,
                       oh.snapshot_count, oh.bucket
                FROM orderbook_hourly oh
                JOIN exchanges e ON e.id = oh.exchange_id
                WHERE oh.bucket >= NOW() - INTERVAL '6 hours'
                ORDER BY oh.bucket DESC, e.name LIMIT 20
            """)
            rows = cur.fetchall()
        conn.close()

        if not rows:
            await update.message.reply_text("📭 Нет данных")
            return

        lines = ["⏱ <b>Latency (6ч)</b>\n"]
        for r in rows:
            flag = " ⚠️" if r["alert_count"] and r["alert_count"] > 0 else ""
            lines.append(
                f"<b>{r['name']}</b> [{r['bucket'].strftime('%H:%M')}] "
                f"{r['avg_internal_latency']}μs | {r['snapshot_count']} snaps{flag}"
            )
        await update.message.reply_text("\n".join(lines), parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")


def main():
    log.info("Starting Telegram bot")
    app = ApplicationBuilder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_start))
    app.add_handler(CommandHandler("ping", cmd_ping))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("report", cmd_report))
    app.add_handler(CommandHandler("exchanges", cmd_exchanges))
    app.add_handler(CommandHandler("latency", cmd_latency))
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()

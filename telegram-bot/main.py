"""
Telegram Bot — Command Interface
Handles /status, /report, /exchanges, /approve, /health commands.
Lightweight — runs as a separate container.
"""

import os
import json
import logging
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
import redis as redis_lib
from telegram import Update, BotCommand
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("tgbot")

BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
DB_URL = os.environ["DATABASE_URL"]
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")


def get_db():
    return psycopg2.connect(DB_URL)


def get_redis():
    return redis_lib.from_url(REDIS_URL, decode_responses=True)


def is_authorized(update: Update) -> bool:
    """Only respond to the owner."""
    return str(update.effective_chat.id) == CHAT_ID


# ---------------------------------------------------------------------------
# /ping — health check
# ---------------------------------------------------------------------------
async def cmd_ping(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_authorized(update):
        return
    await update.message.reply_text("🏓 pong")


# ---------------------------------------------------------------------------
# /status — overview of all parsers
# ---------------------------------------------------------------------------
async def cmd_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_authorized(update):
        return

    r = get_redis()
    conn = get_db()

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT id, name, slug, status 
                FROM exchanges 
                WHERE status IN ('active', 'approved')
                ORDER BY name
            """)
            exchanges = cur.fetchall()

        if not exchanges:
            await update.message.reply_text("Нет активных бирж.")
            return

        lines = ["<b>📡 Статус парсеров</b>\n"]

        for ex in exchanges:
            health_key = f"health:{ex['id']}"
            health_raw = r.get(health_key)

            if health_raw:
                h = json.loads(health_raw)
                status_emoji = {
                    "ok": "🟢",
                    "slow": "🟡",
                    "error": "🔴",
                    "dead": "⚫",
                }.get(h["status"], "❓")

                lines.append(
                    f"{status_emoji} <b>{ex['name']}</b> "
                    f"| {h['msg_per_sec']:.1f} msg/s "
                    f"| latency: {h['avg_latency_us']}μs "
                    f"| errors: {h['errors']}"
                )
            else:
                lines.append(f"⚫ <b>{ex['name']}</b> | нет данных")

        await update.message.reply_html("\n".join(lines))

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# /exchanges — list all exchanges in DB
# ---------------------------------------------------------------------------
async def cmd_exchanges(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_authorized(update):
        return

    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT name, slug, type, status, reputation_score,
                       daily_volume_usd, taker_fee_bps, eu_accessible
                FROM exchanges
                ORDER BY reputation_score DESC NULLS LAST, name
            """)
            rows = cur.fetchall()

        if not rows:
            await update.message.reply_text("База бирж пуста.")
            return

        lines = ["<b>🏦 Биржи в базе</b>\n"]

        status_emoji = {
            "candidate": "📋",
            "scouted": "🔍",
            "approved": "✅",
            "active": "🟢",
            "disabled": "🚫",
        }

        for r in rows:
            emoji = status_emoji.get(r["status"], "❓")
            vol = f"${r['daily_volume_usd']:,.0f}" if r["daily_volume_usd"] else "n/a"
            rep = f"{'⭐' * (r['reputation_score'] or 0)}" if r["reputation_score"] else "—"
            fee = f"{r['taker_fee_bps']}bps" if r["taker_fee_bps"] else "?"
            eu = "🇪🇺" if r["eu_accessible"] else "❌"

            lines.append(
                f"{emoji} <b>{r['name']}</b> [{r['type']}] "
                f"| vol: {vol} | fee: {fee} | {eu} | {rep}"
            )

        await update.message.reply_html("\n".join(lines))

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# /report — last arb report
# ---------------------------------------------------------------------------
async def cmd_report(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_authorized(update):
        return

    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT r.*, 
                       ea.name AS exchange_a_name, 
                       eb.name AS exchange_b_name
                FROM arb_reports r
                JOIN exchanges ea ON r.exchange_a_id = ea.id
                JOIN exchanges eb ON r.exchange_b_id = eb.id
                WHERE r.bidirectional = TRUE
                ORDER BY r.report_date DESC, r.net_spread_ab_bps DESC
                LIMIT 10
            """)
            rows = cur.fetchall()

        if not rows:
            await update.message.reply_text(
                "Двусторонних арбитражных возможностей пока не найдено."
            )
            return

        report_date = rows[0]["report_date"]
        lines = [f"📊 <b>Арбитраж-отчёт за {report_date}</b>\n"]

        for i, r in enumerate(rows, 1):
            lines.append(
                f"<b>{i}. {r['pair']}</b> | "
                f"{r['exchange_a_name']} ↔ {r['exchange_b_name']}\n"
                f"   A→B: <code>{float(r['net_spread_ab_bps']):.2f} bps</code> "
                f"({r['spread_ab_count']}x)\n"
                f"   B→A: <code>{float(r['net_spread_ba_bps']):.2f} bps</code> "
                f"({r['spread_ba_count']}x)\n"
                f"   Глубина: ${float(r['avg_depth_a_usd'] or 0):,.0f} / "
                f"${float(r['avg_depth_b_usd'] or 0):,.0f}\n"
            )

        await update.message.reply_html("\n".join(lines))

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# /approve <slug> — approve exchange for parsing
# ---------------------------------------------------------------------------
async def cmd_approve(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_authorized(update):
        return

    if not ctx.args:
        await update.message.reply_text("Использование: /approve <slug>")
        return

    slug = ctx.args[0].lower()
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE exchanges SET status = 'approved', updated_at = NOW() "
                "WHERE slug = %s AND status IN ('candidate', 'scouted') "
                "RETURNING name",
                (slug,),
            )
            row = cur.fetchone()
            conn.commit()

        if row:
            await update.message.reply_text(f"✅ {row[0]} одобрена для парсинга.")
        else:
            await update.message.reply_text(f"❌ Биржа '{slug}' не найдена или уже одобрена.")

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# /health — detailed health metrics
# ---------------------------------------------------------------------------
async def cmd_health(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_authorized(update):
        return

    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            # Get latest health records
            cur.execute("""
                SELECT DISTINCT ON (exchange_id)
                    ph.*, e.name
                FROM parser_health ph
                JOIN exchanges e ON ph.exchange_id = e.id
                ORDER BY exchange_id, ts DESC
            """)
            rows = cur.fetchall()

        if not rows:
            await update.message.reply_text("Нет данных о здоровье парсеров.")
            return

        lines = ["<b>🏥 Здоровье парсеров</b>\n"]

        for r in rows:
            emoji = {"ok": "🟢", "slow": "🟡", "error": "🔴", "dead": "⚫"}.get(
                r["status"], "❓"
            )
            lines.append(
                f"{emoji} <b>{r['name']}</b>\n"
                f"   Latency: {r['avg_latency_us']}μs | "
                f"Rate: {r['msg_per_sec']:.1f}/s | "
                f"Uptime: {r['uptime_pct']:.1f}%"
            )
            if r["error_message"]:
                lines.append(f"   ⚠️ {r['error_message'][:100]}")

        await update.message.reply_html("\n".join(lines))

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# /dbstats — database size and row counts
# ---------------------------------------------------------------------------
async def cmd_dbstats(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_authorized(update):
        return

    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT 
                    (SELECT COUNT(*) FROM orderbook_snapshots 
                     WHERE ts_local >= NOW() - INTERVAL '24 hours') AS snapshots_24h,
                    (SELECT COUNT(*) FROM orderbook_snapshots) AS snapshots_total,
                    (SELECT COUNT(*) FROM exchanges WHERE status = 'active') AS active_exchanges,
                    (SELECT COUNT(*) FROM arb_reports WHERE bidirectional = TRUE) AS arb_opportunities,
                    (SELECT pg_size_pretty(pg_database_size(current_database()))) AS db_size
            """)
            stats = cur.fetchone()

        lines = [
            "<b>💾 Статистика БД</b>\n",
            f"Размер БД: {stats['db_size']}",
            f"Снапшотов (24ч): {stats['snapshots_24h']:,}",
            f"Снапшотов (всего): {stats['snapshots_total']:,}",
            f"Активных бирж: {stats['active_exchanges']}",
            f"Арб-возможностей: {stats['arb_opportunities']}",
        ]

        await update.message.reply_html("\n".join(lines))

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    log.info("Starting Telegram bot")

    app = Application.builder().token(BOT_TOKEN).build()

    # Register commands
    app.add_handler(CommandHandler("ping", cmd_ping))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("exchanges", cmd_exchanges))
    app.add_handler(CommandHandler("report", cmd_report))
    app.add_handler(CommandHandler("approve", cmd_approve))
    app.add_handler(CommandHandler("health", cmd_health))
    app.add_handler(CommandHandler("dbstats", cmd_dbstats))

    log.info("Bot ready, polling for updates...")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()

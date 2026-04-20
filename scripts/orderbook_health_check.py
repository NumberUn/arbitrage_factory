#!/usr/bin/env python3
"""
Orderbook Health Check — Continuous monitoring (Levels 3 + 4).

Runs hourly, checks all active exchanges for:
  Level 3: Inversion rate, dead feeds, anomalous spreads
  Level 4: Cross-exchange mid-price divergence

Sends Telegram alerts when critical issues are detected.

Usage:
  python orderbook_health_check.py              # check last hour
  python orderbook_health_check.py --window 6h  # check last 6 hours
  python orderbook_health_check.py --json       # machine-readable output
  python orderbook_health_check.py --no-telegram  # suppress alerts
"""

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
from psycopg2.extras import RealDictCursor

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def get_db_connection():
    """Connect to PostgreSQL using DATABASE_URL or default."""
    db_url = os.environ.get(
        "DATABASE_URL", "postgresql://arb:arb@localhost:5432/arbdata"
    )
    try:
        conn = psycopg2.connect(db_url)
        return conn
    except psycopg2.OperationalError as e:
        logger.error(f"Failed to connect to database: {e}")
        sys.exit(1)


def parse_window(window_str: str) -> str:
    """Convert window string to PostgreSQL INTERVAL."""
    mapping = {
        "1h": "1 hour",
        "6h": "6 hours",
        "24h": "24 hours",
        "7d": "7 days",
    }
    return mapping.get(window_str, "1 hour")


def check_inversion_rates(
    conn, window_str: str, threshold: float
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Check 3.1: Inversion Rate
    Returns (warnings, critical) lists of dicts with slug, total, inverted, inversion_pct.
    """
    pg_window = parse_window(window_str)
    query = f"""
    SELECT e.slug,
           COUNT(*) AS total,
           COUNT(*) FILTER (WHERE o.bid_price >= o.ask_price) AS inverted,
           ROUND(100.0 * COUNT(*) FILTER (WHERE o.bid_price >= o.ask_price)
                 / NULLIF(COUNT(*), 0), 1) AS inversion_pct
    FROM orderbook_snapshots o
    JOIN exchanges e ON e.id = o.exchange_id
    WHERE o.ts_local >= NOW() - INTERVAL '{pg_window}'
      AND o.bid_price > 0 AND o.ask_price > 0
      AND e.status = 'active'
    GROUP BY e.slug
    HAVING COUNT(*) FILTER (WHERE o.bid_price >= o.ask_price)::float / COUNT(*) * 100 > 0.1
    ORDER BY inversion_pct DESC;
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query)
        rows = cur.fetchall()

    warnings = []
    critical = []
    for row in rows:
        inv_pct = float(row["inversion_pct"])
        if inv_pct > 10.0:
            critical.append(row)
        elif inv_pct > threshold:
            warnings.append(row)

    return warnings, critical


def check_dead_feeds(conn, window_str: str) -> List[Dict[str, Any]]:
    """
    Check 3.2: Dead Feeds
    Returns list of exchanges with no data in 10+ minutes.
    """
    pg_window = parse_window(window_str)
    query = f"""
    SELECT e.slug,
           MAX(o.ts_local) AS last_snapshot,
           EXTRACT(EPOCH FROM (NOW() - MAX(o.ts_local)))/60 AS minutes_since_last
    FROM exchanges e
    LEFT JOIN orderbook_snapshots o ON o.exchange_id = e.id
      AND o.ts_local >= NOW() - INTERVAL '{pg_window}'
    WHERE e.status = 'active'
    GROUP BY e.slug
    HAVING MAX(o.ts_local) IS NULL
       OR EXTRACT(EPOCH FROM (NOW() - MAX(o.ts_local))) > 600;
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query)
        rows = cur.fetchall()

    return rows


def check_anomalous_spreads(
    conn, window_str: str, threshold: float
) -> List[Dict[str, Any]]:
    """
    Check 3.3: Anomalous Spreads
    Returns exchanges/pairs with avg spread > threshold %.
    """
    pg_window = parse_window(window_str)
    query = f"""
    SELECT e.slug, o.pair,
           ROUND(AVG((o.ask_price - o.bid_price) / NULLIF(o.bid_price, 0) * 100)::numeric, 3) AS avg_spread_pct,
           ROUND(MAX((o.ask_price - o.bid_price) / NULLIF(o.bid_price, 0) * 100)::numeric, 3) AS max_spread_pct,
           COUNT(*) AS samples
    FROM orderbook_snapshots o
    JOIN exchanges e ON e.id = o.exchange_id
    WHERE o.ts_local >= NOW() - INTERVAL '{pg_window}'
      AND o.bid_price > 0 AND o.ask_price > o.bid_price
      AND e.status = 'active'
    GROUP BY e.slug, o.pair
    HAVING AVG((o.ask_price - o.bid_price) / NULLIF(o.bid_price, 0) * 100) > {threshold}
    ORDER BY avg_spread_pct DESC;
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query)
        rows = cur.fetchall()

    return rows


def check_cross_exchange_divergence(
    conn, threshold: float
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Check 4.1: Mid-Price Divergence
    Uses last 5 minutes of data to find latest mid-prices.
    Returns (warnings, critical) lists with slug, pair, mid_price, median_mid, divergence_pct.
    """
    query = """
    WITH latest_mids AS (
        SELECT DISTINCT ON (o.exchange_id, o.pair)
               e.slug, o.pair,
               (o.bid_price + o.ask_price) / 2.0 AS mid_price,
               o.ts_local
        FROM orderbook_snapshots o
        JOIN exchanges e ON e.id = o.exchange_id
        WHERE o.ts_local >= NOW() - INTERVAL '5 minutes'
          AND o.bid_price > 0 AND o.ask_price > o.bid_price
          AND e.status = 'active'
        ORDER BY o.exchange_id, o.pair, o.ts_local DESC
    ),
    pair_medians AS (
        SELECT pair,
               PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY mid_price) AS median_mid,
               COUNT(*) AS exchange_count
        FROM latest_mids
        GROUP BY pair
        HAVING COUNT(*) >= 3
    )
    SELECT lm.slug, lm.pair, lm.mid_price, pm.median_mid,
           ROUND((ABS(lm.mid_price - pm.median_mid) / pm.median_mid * 100)::numeric, 2) AS divergence_pct
    FROM latest_mids lm
    JOIN pair_medians pm ON pm.pair = lm.pair
    WHERE ABS(lm.mid_price - pm.median_mid) / pm.median_mid * 100 > 0.1
    ORDER BY divergence_pct DESC;
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query)
        rows = cur.fetchall()

    warnings = []
    critical = []
    for row in rows:
        div_pct = float(row["divergence_pct"])
        if div_pct > 2.0:
            critical.append(row)
        elif div_pct > threshold:
            warnings.append(row)

    return warnings, critical


def get_per_exchange_summary(conn, window_str: str) -> Dict[str, Dict[str, Any]]:
    """
    Build a summary dict of all active exchanges with their latest metrics.
    Used for human-readable output.
    """
    pg_window = parse_window(window_str)
    query = f"""
    SELECT e.slug, e.name,
           COUNT(*) AS total_snapshots,
           COUNT(*) FILTER (WHERE o.bid_price >= o.ask_price) AS inverted_count,
           ROUND(100.0 * COUNT(*) FILTER (WHERE o.bid_price >= o.ask_price)
                 / NULLIF(COUNT(*), 0), 1) AS inversion_pct,
           ROUND(AVG((o.ask_price - o.bid_price) / NULLIF(o.bid_price, 0) * 100)::numeric, 3) AS avg_spread_pct,
           MAX(o.ts_local) AS last_snapshot,
           EXTRACT(EPOCH FROM (NOW() - MAX(o.ts_local))) AS seconds_since_last
    FROM exchanges e
    LEFT JOIN orderbook_snapshots o ON o.exchange_id = e.id
      AND o.ts_local >= NOW() - INTERVAL '{pg_window}'
    WHERE e.status = 'active'
    GROUP BY e.slug, e.name
    ORDER BY e.slug;
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query)
        rows = cur.fetchall()

    summary = {}
    for row in rows:
        summary[row["slug"]] = row

    return summary


def send_telegram_alert(
    title: str, critical_items: List[str], warning_items: List[str]
):
    """Send alert to Telegram if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID are set."""
    bot_token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")

    if not bot_token or not chat_id:
        logger.debug("Telegram credentials not set; skipping alert")
        return

    try:
        import requests
    except ImportError:
        logger.warning("requests module not available; cannot send Telegram alert")
        return

    message = f"🏥 {title}\n\n"

    if critical_items:
        message += "🚨 Critical issues detected:\n"
        for item in critical_items:
            message += f"• {item}\n"
        message += "\n"

    if warning_items:
        message += "⚠️  Warnings:\n"
        for item in warning_items:
            message += f"• {item}\n"
        message += "\n"

    message += "Run: `python orderbook_health_check.py` for details"

    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {"chat_id": chat_id, "text": message, "parse_mode": "Markdown"}

    try:
        response = requests.post(url, json=payload, timeout=10)
        if response.status_code == 200:
            logger.info("Telegram alert sent successfully")
        else:
            logger.warning(
                f"Telegram alert failed with status {response.status_code}: {response.text}"
            )
    except Exception as e:
        logger.error(f"Failed to send Telegram alert: {e}")


def format_human_output(
    window_str: str,
    per_exchange: Dict[str, Dict[str, Any]],
    inv_warnings: List[Dict[str, Any]],
    inv_critical: List[Dict[str, Any]],
    dead_feeds: List[Dict[str, Any]],
    spread_warnings: List[Dict[str, Any]],
    div_warnings: List[Dict[str, Any]],
    div_critical: List[Dict[str, Any]],
) -> str:
    """Format all checks into human-readable output."""
    output = []
    output.append("=== ORDERBOOK HEALTH CHECK ===")
    output.append(f"Window: last {window_str}")
    output.append(f"Checked at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
    output.append("")

    output.append("--- Level 3: Per-Exchange Health ---")
    output.append("")

    # Sort exchanges by health status
    healthy = []
    warned = []
    critical = []
    dead = []

    for slug, data in per_exchange.items():
        inv_pct = float(data["inversion_pct"]) if data["inversion_pct"] else 0.0
        spread_pct = float(data["avg_spread_pct"]) if data["avg_spread_pct"] else 0.0
        seconds_since = float(data["seconds_since_last"]) if data["seconds_since_last"] else None

        # Check if dead
        if seconds_since is None or seconds_since > 600:
            dead.append((slug, seconds_since))
            continue

        # Check if critical
        if inv_pct > 10.0:
            critical.append((slug, inv_pct, spread_pct, seconds_since))
            continue

        # Check if warned
        if inv_pct > 1.0 or spread_pct > 2.0:
            warned.append((slug, inv_pct, spread_pct, seconds_since))
            continue

        # Healthy
        healthy.append((slug, inv_pct, spread_pct, seconds_since))

    # Output in order: healthy, warned, critical, dead
    for slug, inv_pct, spread_pct, seconds_since in healthy:
        time_str = _format_time_ago(seconds_since)
        output.append(
            f"✅ {slug:12} | inv: {inv_pct:5.1f}% | spread: {spread_pct:6.3f}% | last: {time_str}"
        )

    for slug, inv_pct, spread_pct, seconds_since in warned:
        time_str = _format_time_ago(seconds_since)
        output.append(
            f"⚠️  {slug:12} | inv: {inv_pct:5.1f}% | spread: {spread_pct:6.3f}% | last: {time_str}"
        )

    for slug, inv_pct, spread_pct, seconds_since in critical:
        time_str = _format_time_ago(seconds_since)
        output.append(
            f"🚨 {slug:12} | inv: {inv_pct:5.1f}% | spread: {spread_pct:6.3f}% | last: {time_str}"
        )

    for slug, seconds_since in dead:
        if seconds_since is None:
            output.append(f"💀 {slug:12} | NO DATA in last {window_str}")
        else:
            minutes_since = int(seconds_since / 60)
            output.append(f"💀 {slug:12} | NO DATA for {minutes_since} minutes")

    output.append("")

    if spread_warnings:
        output.append("--- Anomalous Spreads ---")
        output.append("")
        for row in spread_warnings:
            output.append(
                f"⚠️  {row['slug']:10} | {row['pair']:12} | avg: {row['avg_spread_pct']:6.3f}% | max: {row['max_spread_pct']:6.3f}%"
            )
        output.append("")

    if div_warnings or div_critical:
        output.append("--- Level 4: Cross-Exchange Divergence ---")
        output.append("")
        for row in div_warnings:
            output.append(
                f"⚠️  {row['slug']:10} | {row['pair']:12} | mid: {row['mid_price']:10.2f} | median: {row['median_mid']:10.2f} | div: {row['divergence_pct']:5.2f}%"
            )
        for row in div_critical:
            output.append(
                f"🚨 {row['slug']:10} | {row['pair']:12} | mid: {row['mid_price']:10.2f} | median: {row['median_mid']:10.2f} | div: {row['divergence_pct']:5.2f}%"
            )
        output.append("")

    output.append("--- Summary ---")
    total_exchanges = len(per_exchange)
    healthy_count = len(
        [e for e in per_exchange.values() if e["seconds_since_last"] is not None and e["seconds_since_last"] <= 600]
    )
    warning_count = len(warned) + len(spread_warnings) + len(div_warnings)
    critical_count = len(critical) + len(inv_critical) + len(div_critical)
    dead_count = len(dead)

    output.append(f"Healthy: {healthy_count}/{total_exchanges}")
    output.append(f"Warnings: {warning_count}")
    output.append(f"Critical: {critical_count}")
    output.append(f"Dead: {dead_count}")

    return "\n".join(output)


def _format_time_ago(seconds: Optional[float]) -> str:
    """Format seconds into a human-readable 'X ago' string."""
    if seconds is None:
        return "unknown"
    if seconds < 60:
        return f"{int(seconds)}s ago"
    if seconds < 3600:
        return f"{int(seconds / 60)}m ago"
    return f"{int(seconds / 3600)}h ago"


def format_json_output(
    window_str: str,
    per_exchange: Dict[str, Dict[str, Any]],
    inv_warnings: List[Dict[str, Any]],
    inv_critical: List[Dict[str, Any]],
    dead_feeds: List[Dict[str, Any]],
    spread_warnings: List[Dict[str, Any]],
    div_warnings: List[Dict[str, Any]],
    div_critical: List[Dict[str, Any]],
) -> str:
    """Format all checks into JSON output."""
    result = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "window": window_str,
        "level_3": {
            "inversion": {
                "warnings": [dict(row) for row in inv_warnings],
                "critical": [dict(row) for row in inv_critical],
            },
            "dead_feeds": [dict(row) for row in dead_feeds],
            "anomalous_spreads": [dict(row) for row in spread_warnings],
        },
        "level_4": {
            "divergence": {
                "warnings": [dict(row) for row in div_warnings],
                "critical": [dict(row) for row in div_critical],
            }
        },
        "summary": {
            "total_exchanges": len(per_exchange),
            "warning_count": len(inv_warnings)
            + len(dead_feeds)
            + len(spread_warnings)
            + len(div_warnings),
            "critical_count": len(inv_critical) + len(div_critical),
        },
    }
    return json.dumps(result, indent=2, default=str)


def main():
    parser = argparse.ArgumentParser(
        description="Orderbook health check (Levels 3 & 4)"
    )
    parser.add_argument(
        "--window",
        default="1h",
        choices=["1h", "6h", "24h", "7d"],
        help="Lookback window (default: 1h)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output as JSON instead of human-readable",
    )
    parser.add_argument(
        "--no-telegram",
        action="store_true",
        help="Suppress Telegram alerts",
    )
    parser.add_argument(
        "--threshold-inversion",
        type=float,
        default=1.0,
        help="Inversion % to trigger alert (default: 1.0)",
    )
    parser.add_argument(
        "--threshold-divergence",
        type=float,
        default=0.5,
        help="Cross-exchange divergence % to trigger alert (default: 0.5)",
    )
    args = parser.parse_args()

    # Connect to DB
    conn = get_db_connection()
    logger.info(f"Connected to database; checking window={args.window}")

    try:
        # Level 3 checks
        logger.debug("Running Level 3 checks...")
        inv_warnings, inv_critical = check_inversion_rates(
            conn, args.window, args.threshold_inversion
        )
        dead_feeds = check_dead_feeds(conn, args.window)
        spread_warnings = check_anomalous_spreads(conn, args.window, threshold=2.0)

        # Level 4 checks
        logger.debug("Running Level 4 checks...")
        div_warnings, div_critical = check_cross_exchange_divergence(
            conn, args.threshold_divergence
        )

        # Per-exchange summary (for human output)
        per_exchange = get_per_exchange_summary(conn, args.window)

        # Determine exit code
        has_critical = len(inv_critical) > 0 or len(div_critical) > 0 or len(dead_feeds) > 0
        exit_code = 2 if has_critical else 0

        # Output
        if args.json:
            output = format_json_output(
                args.window,
                per_exchange,
                inv_warnings,
                inv_critical,
                dead_feeds,
                spread_warnings,
                div_warnings,
                div_critical,
            )
            print(output)
        else:
            output = format_human_output(
                args.window,
                per_exchange,
                inv_warnings,
                inv_critical,
                dead_feeds,
                spread_warnings,
                div_warnings,
                div_critical,
            )
            print(output)

        # Send Telegram alerts if needed
        if not args.no_telegram and (inv_critical or dead_feeds or div_critical):
            critical_items = []
            warning_items = []

            for row in inv_critical:
                critical_items.append(
                    f"{row['slug']}: {row['inversion_pct']}% inverted orderbooks"
                )

            for row in dead_feeds:
                minutes = (
                    int(row["minutes_since_last"])
                    if row["minutes_since_last"]
                    else "unknown"
                )
                critical_items.append(f"{row['slug']}: no data for {minutes}+ minutes")

            for row in div_critical:
                critical_items.append(
                    f"{row['slug']}: mid-price diverged {row['divergence_pct']}% from market on {row['pair']}"
                )

            for row in inv_warnings:
                warning_items.append(
                    f"{row['slug']}: {row['inversion_pct']}% inversion rate"
                )

            for row in div_warnings:
                warning_items.append(
                    f"{row['slug']}: mid-price diverged {row['divergence_pct']}% from market on {row['pair']}"
                )

            send_telegram_alert(
                "ORDERBOOK HEALTH CHECK", critical_items, warning_items
            )

        sys.exit(exit_code)

    except Exception as e:
        logger.error(f"Unexpected error: {e}", exc_info=True)
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()

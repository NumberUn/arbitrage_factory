"""
Daily Arbitrage Analyzer
Runs at 00:05 UTC, processes previous day's orderbook snapshots.

Key logic: finds exchange pairs where spreads are profitable in BOTH directions
(buy A sell B AND buy B sell A) so that no cross-exchange transfers are needed.
"""

import os
import json
import logging
from datetime import datetime, timedelta, timezone
from itertools import combinations

import psycopg2
import psycopg2.extras
import redis
import schedule
import time as time_module
from telegram_notify import send_telegram_report

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("analyzer")

DB_URL = os.environ["DATABASE_URL"]
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")
CRON_SCHEDULE = os.environ.get("CRON_SCHEDULE", "5 0 * * *")


def get_db():
    return psycopg2.connect(DB_URL)


def get_active_exchanges(conn):
    """Get all exchanges with active parsers."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT e.id, e.name, e.slug, e.taker_fee_bps
            FROM exchanges e
            WHERE e.status = 'active'
        """)
        return cur.fetchall()


def analyze_pair(conn, exch_a, exch_b, pair, report_date):
    """
    Analyze arbitrage opportunity between two exchanges for a single pair.
    
    Logic:
    1. Get all snapshots for both exchanges for the day
    2. Match by closest timestamp (within 500ms tolerance)
    3. Calculate spread in both directions
    4. Only flag as "bidirectional" if BOTH directions show profit after fees
    """
    yesterday = report_date - timedelta(days=1)

    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        # Get matched snapshots using time-bucket join
        # TimescaleDB time_bucket aligns timestamps for comparison
        cur.execute("""
            WITH 
            snaps_a AS (
                SELECT 
                    time_bucket('1 second', ts_local) AS bucket,
                    bid_price, ask_price, bid_depth_usd, ask_depth_usd
                FROM orderbook_snapshots
                WHERE exchange_id = %s AND pair = %s
                  AND ts_local >= %s AND ts_local < %s
            ),
            snaps_b AS (
                SELECT 
                    time_bucket('1 second', ts_local) AS bucket,
                    bid_price, ask_price, bid_depth_usd, ask_depth_usd
                FROM orderbook_snapshots
                WHERE exchange_id = %s AND pair = %s
                  AND ts_local >= %s AND ts_local < %s
            ),
            matched AS (
                SELECT 
                    a.bid_price AS a_bid, a.ask_price AS a_ask,
                    b.bid_price AS b_bid, b.ask_price AS b_ask,
                    a.bid_depth_usd AS a_depth, b.bid_depth_usd AS b_depth,
                    -- Spread A→B: sell on A (a_bid), buy on B (b_ask)
                    (a.bid_price - b.ask_price) / b.ask_price * 10000 AS spread_ab_bps,
                    -- Spread B→A: sell on B (b_bid), buy on A (a_ask)
                    (b.bid_price - a.ask_price) / a.ask_price * 10000 AS spread_ba_bps
                FROM snaps_a a
                JOIN snaps_b b ON a.bucket = b.bucket
                WHERE a.bid_price > 0 AND a.ask_price > 0
                  AND b.bid_price > 0 AND b.ask_price > 0
            )
            SELECT
                AVG(spread_ab_bps) AS spread_ab_mean,
                MAX(spread_ab_bps) AS spread_ab_max,
                COUNT(*) FILTER (WHERE spread_ab_bps > 0) AS spread_ab_count,
                AVG(spread_ba_bps) AS spread_ba_mean,
                MAX(spread_ba_bps) AS spread_ba_max,
                COUNT(*) FILTER (WHERE spread_ba_bps > 0) AS spread_ba_count,
                AVG(a_depth) AS avg_depth_a,
                AVG(b_depth) AS avg_depth_b,
                COUNT(*) AS total_matched
            FROM matched
        """, (
            exch_a["id"], pair, yesterday, report_date,
            exch_b["id"], pair, yesterday, report_date,
        ))
        result = cur.fetchone()

    if not result or result["total_matched"] == 0:
        return None

    # Calculate net spreads after fees
    fee_a = float(exch_a.get("taker_fee_bps") or 10)  # default 10bps
    fee_b = float(exch_b.get("taker_fee_bps") or 10)
    total_fees = fee_a + fee_b

    net_ab = (result["spread_ab_mean"] or 0) - total_fees
    net_ba = (result["spread_ba_mean"] or 0) - total_fees

    # Bidirectional = profitable in BOTH directions after fees
    # Require at least 10 occurrences in each direction
    bidirectional = (
        net_ab > 0 and net_ba > 0
        and (result["spread_ab_count"] or 0) >= 10
        and (result["spread_ba_count"] or 0) >= 10
    )

    return {
        "exchange_a_id": exch_a["id"],
        "exchange_b_id": exch_b["id"],
        "pair": pair,
        "spread_ab_mean_bps": result["spread_ab_mean"],
        "spread_ab_max_bps": result["spread_ab_max"],
        "spread_ab_count": result["spread_ab_count"],
        "spread_ba_mean_bps": result["spread_ba_mean"],
        "spread_ba_max_bps": result["spread_ba_max"],
        "spread_ba_count": result["spread_ba_count"],
        "net_spread_ab_bps": net_ab,
        "net_spread_ba_bps": net_ba,
        "avg_depth_a_usd": result["avg_depth_a"],
        "avg_depth_b_usd": result["avg_depth_b"],
        "bidirectional": bidirectional,
        "total_fees_bps": total_fees,
    }


def run_daily_analysis():
    """Main analysis entry point — called daily at 00:05 UTC."""
    report_date = datetime.now(timezone.utc).date()
    log.info(f"Starting daily analysis for {report_date}")

    conn = get_db()
    try:
        exchanges = get_active_exchanges(conn)
        log.info(f"Active exchanges: {len(exchanges)}")

        if len(exchanges) < 2:
            log.warning("Need at least 2 active exchanges for arb analysis")
            return

        # Get common pairs across exchanges
        pairs = get_common_pairs(conn, [e["id"] for e in exchanges])
        log.info(f"Common pairs to analyze: {pairs}")

        results = []
        bidirectional_results = []

        # Check every exchange pair combination
        for exch_a, exch_b in combinations(exchanges, 2):
            for pair in pairs:
                result = analyze_pair(conn, exch_a, exch_b, pair, report_date)
                if result:
                    results.append(result)
                    if result["bidirectional"]:
                        bidirectional_results.append({
                            **result,
                            "exchange_a_name": exch_a["name"],
                            "exchange_b_name": exch_b["name"],
                        })

                    # Save to DB
                    save_report(conn, report_date, result)

        conn.commit()

        log.info(f"Analysis complete: {len(results)} pairs analyzed, "
                 f"{len(bidirectional_results)} bidirectional opportunities")

        # Send Telegram notification
        send_telegram_report(report_date, bidirectional_results)

    finally:
        conn.close()


def get_common_pairs(conn, exchange_ids):
    """Find trading pairs that are tracked on at least 2 exchanges."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT pair, COUNT(DISTINCT exchange_id) AS exch_count
            FROM orderbook_snapshots
            WHERE exchange_id = ANY(%s)
              AND ts_local >= NOW() - INTERVAL '1 day'
            GROUP BY pair
            HAVING COUNT(DISTINCT exchange_id) >= 2
        """, (exchange_ids,))
        return [row[0] for row in cur.fetchall()]


def save_report(conn, report_date, result):
    """Insert or update arb report row."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO arb_reports (
                report_date, exchange_a_id, exchange_b_id, pair,
                spread_ab_mean_bps, spread_ab_max_bps, spread_ab_count,
                spread_ba_mean_bps, spread_ba_max_bps, spread_ba_count,
                net_spread_ab_bps, net_spread_ba_bps,
                avg_depth_a_usd, avg_depth_b_usd, bidirectional
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (report_date, exchange_a_id, exchange_b_id, pair)
            DO UPDATE SET
                spread_ab_mean_bps = EXCLUDED.spread_ab_mean_bps,
                spread_ab_max_bps = EXCLUDED.spread_ab_max_bps,
                spread_ab_count = EXCLUDED.spread_ab_count,
                spread_ba_mean_bps = EXCLUDED.spread_ba_mean_bps,
                spread_ba_max_bps = EXCLUDED.spread_ba_max_bps,
                spread_ba_count = EXCLUDED.spread_ba_count,
                net_spread_ab_bps = EXCLUDED.net_spread_ab_bps,
                net_spread_ba_bps = EXCLUDED.net_spread_ba_bps,
                avg_depth_a_usd = EXCLUDED.avg_depth_a_usd,
                avg_depth_b_usd = EXCLUDED.avg_depth_b_usd,
                bidirectional = EXCLUDED.bidirectional
        """, (
            report_date,
            result["exchange_a_id"], result["exchange_b_id"], result["pair"],
            result["spread_ab_mean_bps"], result["spread_ab_max_bps"], result["spread_ab_count"],
            result["spread_ba_mean_bps"], result["spread_ba_max_bps"], result["spread_ba_count"],
            result["net_spread_ab_bps"], result["net_spread_ba_bps"],
            result["avg_depth_a_usd"], result["avg_depth_b_usd"],
            result["bidirectional"],
        ))


def main():
    log.info("Analyzer started, scheduling daily run")

    # Parse cron — for simplicity, using schedule library
    # CRON_SCHEDULE format: "5 0 * * *" → run at 00:05
    hour, minute = 0, 5
    parts = CRON_SCHEDULE.strip('"').split()
    if len(parts) >= 2:
        minute = int(parts[0])
        hour = int(parts[1])

    run_time = f"{hour:02d}:{minute:02d}"
    log.info(f"Scheduled daily analysis at {run_time} UTC")

    schedule.every().day.at(run_time).do(run_daily_analysis)

    # Also run immediately on first start (for testing)
    # run_daily_analysis()

    while True:
        schedule.run_pending()
        time_module.sleep(30)


if __name__ == "__main__":
    main()

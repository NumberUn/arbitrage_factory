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

    Two-pass logic:
    Pass 1: Standard spread analysis — find exchange pairs with net > 0 in each direction.
    Pass 2: Round-trip analysis — for seconds where one direction is profitable (spread > fees),
             check the reverse leg. If forward + reverse - 2×fees > 0, the round-trip is viable.
             This captures opportunities where one direction is strong enough to cover a
             weak/negative reverse, expanding the set of viable arb pairs.
    """
    yesterday = report_date - timedelta(days=1)

    # Calculate fees upfront (needed in SQL for round-trip FILTER)
    fee_a = float(exch_a.get("taker_fee_bps") or 10)  # default 10bps
    fee_b = float(exch_b.get("taker_fee_bps") or 10)
    total_fees = fee_a + fee_b

    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        # Combined query: original metrics + round-trip metrics in one pass
        cur.execute("""
            WITH
            snaps_a AS (
                SELECT
                    time_bucket('1 second', ts_local) AS bucket,
                    AVG(bid_price) as bid_price, AVG(ask_price) as ask_price,
                    AVG(bid_depth_usd) as bid_depth_usd, AVG(ask_depth_usd) as ask_depth_usd
                FROM orderbook_snapshots
                WHERE exchange_id = %(a_id)s AND pair = %(pair)s
                  AND ts_local >= %(start)s AND ts_local < %(end)s
                  AND bid_price > 0 AND ask_price > 0
                GROUP BY bucket
            ),
            snaps_b AS (
                SELECT
                    time_bucket('1 second', ts_local) AS bucket,
                    AVG(bid_price) as bid_price, AVG(ask_price) as ask_price,
                    AVG(bid_depth_usd) as bid_depth_usd, AVG(ask_depth_usd) as ask_depth_usd
                FROM orderbook_snapshots
                WHERE exchange_id = %(b_id)s AND pair = %(pair)s
                  AND ts_local >= %(start)s AND ts_local < %(end)s
                  AND bid_price > 0 AND ask_price > 0
                GROUP BY bucket
            ),
            matched AS (
                SELECT
                    (a.bid_price - b.ask_price) / b.ask_price * 10000 AS spread_ab_bps,
                    (b.bid_price - a.ask_price) / a.ask_price * 10000 AS spread_ba_bps,
                    a.bid_depth_usd AS a_depth, b.bid_depth_usd AS b_depth
                FROM snaps_a a
                JOIN snaps_b b ON a.bucket = b.bucket
                WHERE a.bid_price > 0 AND a.ask_price > 0
                  AND b.bid_price > 0 AND b.ask_price > 0
            )
            SELECT
                -- Pass 1: Standard metrics (9 columns)
                AVG(spread_ab_bps) AS spread_ab_mean,
                MAX(spread_ab_bps) AS spread_ab_max,
                COUNT(*) FILTER (WHERE spread_ab_bps > 0) AS spread_ab_count,
                AVG(spread_ba_bps) AS spread_ba_mean,
                MAX(spread_ba_bps) AS spread_ba_max,
                COUNT(*) FILTER (WHERE spread_ba_bps > 0) AS spread_ba_count,
                AVG(a_depth) AS avg_depth_a,
                AVG(b_depth) AS avg_depth_b,
                COUNT(*) AS total_matched,

                -- Pass 2: Round-trip metrics (8 columns)
                -- When AB is profitable: what's the reverse BA?
                COALESCE(AVG(spread_ba_bps) FILTER (WHERE spread_ab_bps > %(fees)s), 0) AS rt_avg_reverse_ab,
                COALESCE(MAX(spread_ba_bps) FILTER (WHERE spread_ab_bps > %(fees)s), 0) AS rt_max_reverse_ab,
                COUNT(*) FILTER (WHERE spread_ab_bps > %(fees)s) AS rt_ab_count,
                -- When BA is profitable: what's the reverse AB?
                COALESCE(AVG(spread_ab_bps) FILTER (WHERE spread_ba_bps > %(fees)s), 0) AS rt_avg_reverse_ba,
                COALESCE(MAX(spread_ab_bps) FILTER (WHERE spread_ba_bps > %(fees)s), 0) AS rt_max_reverse_ba,
                COUNT(*) FILTER (WHERE spread_ba_bps > %(fees)s) AS rt_ba_count,
                -- Gross round-trip (forward + reverse spread, before double fees)
                COALESCE(AVG(spread_ab_bps + spread_ba_bps) FILTER (WHERE spread_ab_bps > %(fees)s), 0) AS rt_gross_ab,
                COALESCE(AVG(spread_ab_bps + spread_ba_bps) FILTER (WHERE spread_ba_bps > %(fees)s), 0) AS rt_gross_ba
            FROM matched
        """, {
            "a_id": exch_a["id"], "b_id": exch_b["id"], "pair": pair,
            "start": yesterday, "end": report_date,
            "fees": total_fees,
        })
        result = cur.fetchone()

    if not result or result["total_matched"] == 0:
        return None

    net_ab = (result["spread_ab_mean"] or 0) - total_fees
    net_ba = (result["spread_ba_mean"] or 0) - total_fees

    # Round-trip net: gross sum of both legs minus 2× fees (each leg pays fees)
    rt_net_ab = (result["rt_gross_ab"] or 0) - 2 * total_fees
    rt_net_ba = (result["rt_gross_ba"] or 0) - 2 * total_fees

    # Bidirectional = profitable in BOTH directions after fees
    bidirectional = (
        net_ab > 0 and net_ba > 0
        and (result["spread_ab_count"] or 0) >= 10
        and (result["spread_ba_count"] or 0) >= 10
    )

    # Round-trip viable = at least one direction has positive round-trip with >= 10 data points
    round_trip_viable = (
        (rt_net_ab > 0 and (result["rt_ab_count"] or 0) >= 10) or
        (rt_net_ba > 0 and (result["rt_ba_count"] or 0) >= 10)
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
        # Round-trip fields
        "round_trip_ab_net_bps": rt_net_ab,
        "round_trip_ba_net_bps": rt_net_ba,
        "round_trip_ab_count": result["rt_ab_count"] or 0,
        "round_trip_ba_count": result["rt_ba_count"] or 0,
        "avg_reverse_leg_ab": result["rt_avg_reverse_ab"],
        "avg_reverse_leg_ba": result["rt_avg_reverse_ba"],
        "max_reverse_leg_ab": result["rt_max_reverse_ab"],
        "max_reverse_leg_ba": result["rt_max_reverse_ba"],
        "round_trip_viable": round_trip_viable,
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
        round_trip_results = []

        # Check every exchange pair combination
        for exch_a, exch_b in combinations(exchanges, 2):
            for pair in pairs:
                result = analyze_pair(conn, exch_a, exch_b, pair, report_date)
                if result:
                    results.append(result)

                    enriched = {
                        **result,
                        "exchange_a_name": exch_a["name"],
                        "exchange_b_name": exch_b["name"],
                    }

                    if result["bidirectional"]:
                        bidirectional_results.append(enriched)

                    # Round-trip: viable but NOT already bidirectional (those are stronger)
                    if result.get("round_trip_viable") and not result["bidirectional"]:
                        round_trip_results.append(enriched)

                    # Save to DB
                    save_report(conn, report_date, result)

        conn.commit()

        log.info(f"Analysis complete: {len(results)} pairs analyzed, "
                 f"{len(bidirectional_results)} bidirectional, "
                 f"{len(round_trip_results)} round-trip opportunities")

        # Send Telegram notification
        send_telegram_report(report_date, bidirectional_results, round_trip_results)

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
    """Insert or update arb report row (includes round-trip columns)."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO arb_reports (
                report_date, exchange_a_id, exchange_b_id, pair,
                spread_ab_mean_bps, spread_ab_max_bps, spread_ab_count,
                spread_ba_mean_bps, spread_ba_max_bps, spread_ba_count,
                net_spread_ab_bps, net_spread_ba_bps,
                avg_depth_a_usd, avg_depth_b_usd, bidirectional,
                round_trip_ab_net_bps, round_trip_ba_net_bps,
                round_trip_ab_count, round_trip_ba_count,
                avg_reverse_leg_ab, avg_reverse_leg_ba,
                max_reverse_leg_ab, max_reverse_leg_ba,
                round_trip_viable
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s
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
                bidirectional = EXCLUDED.bidirectional,
                round_trip_ab_net_bps = EXCLUDED.round_trip_ab_net_bps,
                round_trip_ba_net_bps = EXCLUDED.round_trip_ba_net_bps,
                round_trip_ab_count = EXCLUDED.round_trip_ab_count,
                round_trip_ba_count = EXCLUDED.round_trip_ba_count,
                avg_reverse_leg_ab = EXCLUDED.avg_reverse_leg_ab,
                avg_reverse_leg_ba = EXCLUDED.avg_reverse_leg_ba,
                max_reverse_leg_ab = EXCLUDED.max_reverse_leg_ab,
                max_reverse_leg_ba = EXCLUDED.max_reverse_leg_ba,
                round_trip_viable = EXCLUDED.round_trip_viable
        """, (
            report_date,
            result["exchange_a_id"], result["exchange_b_id"], result["pair"],
            result["spread_ab_mean_bps"], result["spread_ab_max_bps"], result["spread_ab_count"],
            result["spread_ba_mean_bps"], result["spread_ba_max_bps"], result["spread_ba_count"],
            result["net_spread_ab_bps"], result["net_spread_ba_bps"],
            result["avg_depth_a_usd"], result["avg_depth_b_usd"],
            result["bidirectional"],
            result.get("round_trip_ab_net_bps"),
            result.get("round_trip_ba_net_bps"),
            result.get("round_trip_ab_count"),
            result.get("round_trip_ba_count"),
            result.get("avg_reverse_leg_ab"),
            result.get("avg_reverse_leg_ba"),
            result.get("max_reverse_leg_ab"),
            result.get("max_reverse_leg_ba"),
            result.get("round_trip_viable", False),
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

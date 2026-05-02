"""
Daily Arbitrage Analyzer
Runs at 00:05 UTC, processes previous day's orderbook snapshots.

Key logic: finds exchange pairs where spreads are profitable in BOTH directions
(buy A sell B AND buy B sell A) so that no cross-exchange transfers are needed.
"""

import os
import json
import logging
import re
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


# Mirrors Go normalizeQuoteArb in parsers/go-parser/arb_analyzer.go (lines 755-758).
# Folds USD-equivalent stablecoin quotes so cross-quote pairs can be matched
# (e.g. DOGE/USD on dYdX ↔ DOGE/USDT on Toobit → both → DOGE/$).
# QUOTE-side only: BTC/EUR stays distinct, ETH/BTC stays distinct, WETH/USD
# stays distinct from ETH/USD (different base symbol).
_QUOTE_NORM_RE = re.compile(r"/(USDT|USDC|USD)$")


def normalize_pair_quote(pair: str) -> str:
    """Return canonical form for cross-quote pair matching."""
    return _QUOTE_NORM_RE.sub("/$", pair)


def get_db():
    # T-139: raise per-session statement_timeout above the global 5min cap set in
    # T-126. analyze_pair() queries on the 28GB orderbook_snapshots hypertable
    # routinely take 2-3+ minutes and were getting killed mid-run, causing the
    # nightly crash. Mirrors the Go daily-report-runner fix from T-136.
    conn = psycopg2.connect(DB_URL)
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = '15min'")
    conn.commit()
    return conn


def get_active_exchanges(conn):
    """Get all exchanges with active parsers."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT e.id, e.name, e.slug, e.taker_fee_bps
            FROM exchanges e
            WHERE e.status = 'active'
        """)
        return cur.fetchall()


def analyze_pair(conn, exch_a, exch_b, pair_a, pair_b, norm_pair, report_date):
    """
    Analyze arbitrage opportunity between two exchanges for a single normalized pair.

    pair_a and pair_b are each exchange's ORIGINAL trading symbol (e.g. "DOGE/USD"
    vs "DOGE/USDT"). norm_pair is the shared canonical form (e.g. "DOGE/$") used
    for matching and reporting. SQL filters use the per-exchange original symbol.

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
        # Combined query: original metrics + round-trip metrics in one pass.
        #
        # T-142: source rows now come from the orderbook_1min continuous
        # aggregate (infra/sql/012_orderbook_1min_cagg.sql) instead of the raw
        # orderbook_snapshots hypertable. The cagg pre-buckets into 1-minute
        # windows per (exchange_id, pair) and pre-computes the per-bucket
        # aggregates we used to compute on the fly:
        #     MAX(bid_price)      → bid_price_max     (best bid in bucket)
        #     MIN(ask_price)      → ask_price_min     (best ask in bucket)
        #     AVG(bid_depth_usd)  → bid_depth_usd_avg
        #     AVG(ask_depth_usd)  → ask_depth_usd_avg
        # Same MAX/MIN best-case-spread semantics as before (Jensen's inequality
        # argument from T-062 still holds: AVG would dilute spread spikes).
        #
        # Bucket size change: 1s → 1min. spread_ab_count / spread_ba_count now
        # count MINUTES with positive spread, not seconds. The threshold of
        # `>= 10` (set in the bidirectional check below) used to mean "≥10s of
        # profitable spread out of 86400s/day"; it now means "≥10 min out of
        # ~1440 min/day" ≈ 0.7% of the day. Tighter, more meaningful signal —
        # kept at 10 for now, architect can tune later.
        cur.execute("""
            WITH
            snaps_a AS (
                SELECT
                    bucket_ts AS bucket,
                    bid_price_max     AS bid_price,
                    ask_price_min     AS ask_price,
                    bid_depth_usd_avg AS bid_depth_usd,
                    ask_depth_usd_avg AS ask_depth_usd
                FROM orderbook_1min
                WHERE exchange_id = %(a_id)s AND pair = %(pair_a)s
                  AND bucket_ts >= %(start)s AND bucket_ts < %(end)s
                  AND bid_price_max > 0 AND ask_price_min > 0
                  AND ask_price_min > bid_price_max
            ),
            snaps_b AS (
                SELECT
                    bucket_ts AS bucket,
                    bid_price_max     AS bid_price,
                    ask_price_min     AS ask_price,
                    bid_depth_usd_avg AS bid_depth_usd,
                    ask_depth_usd_avg AS ask_depth_usd
                FROM orderbook_1min
                WHERE exchange_id = %(b_id)s AND pair = %(pair_b)s
                  AND bucket_ts >= %(start)s AND bucket_ts < %(end)s
                  AND bid_price_max > 0 AND ask_price_min > 0
                  AND ask_price_min > bid_price_max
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
                  AND ABS((a.bid_price - b.ask_price) / NULLIF(b.ask_price, 0) * 10000) < 500
                  AND ABS((b.bid_price - a.ask_price) / NULLIF(a.ask_price, 0) * 10000) < 500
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
            "a_id": exch_a["id"], "b_id": exch_b["id"],
            "pair_a": pair_a, "pair_b": pair_b,
            "start": yesterday, "end": report_date,
            "fees": total_fees,
        })
        result = cur.fetchone()

    if not result or result["total_matched"] == 0:
        return None

    net_ab = float(result["spread_ab_mean"] or 0) - total_fees
    net_ba = float(result["spread_ba_mean"] or 0) - total_fees

    # Round-trip net: gross sum of both legs minus 2× fees (each leg pays fees)
    rt_net_ab = float(result["rt_gross_ab"] or 0) - 2 * total_fees
    rt_net_ba = float(result["rt_gross_ba"] or 0) - 2 * total_fees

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
        # `pair` carries the normalized form (e.g. DOGE/$) — used for display and
        # as the arb_reports unique key. Per-exchange original symbols are kept
        # only for SQL filtering above.
        "pair": norm_pair,
        "pair_a": pair_a,
        "pair_b": pair_b,
        "spread_ab_mean_bps": float(result["spread_ab_mean"] or 0),
        "spread_ab_max_bps": float(result["spread_ab_max"] or 0),
        "spread_ab_count": result["spread_ab_count"] or 0,
        "spread_ba_mean_bps": float(result["spread_ba_mean"] or 0),
        "spread_ba_max_bps": float(result["spread_ba_max"] or 0),
        "spread_ba_count": result["spread_ba_count"] or 0,
        "net_spread_ab_bps": net_ab,
        "net_spread_ba_bps": net_ba,
        "avg_depth_a_usd": float(result["avg_depth_a"] or 0),
        "avg_depth_b_usd": float(result["avg_depth_b"] or 0),
        "bidirectional": bidirectional,
        "total_fees_bps": total_fees,
        # Round-trip fields
        "round_trip_ab_net_bps": rt_net_ab,
        "round_trip_ba_net_bps": rt_net_ba,
        "round_trip_ab_count": result["rt_ab_count"] or 0,
        "round_trip_ba_count": result["rt_ba_count"] or 0,
        "avg_reverse_leg_ab": float(result["rt_avg_reverse_ab"] or 0),
        "avg_reverse_leg_ba": float(result["rt_avg_reverse_ba"] or 0),
        "max_reverse_leg_ab": float(result["rt_max_reverse_ab"] or 0),
        "max_reverse_leg_ba": float(result["rt_max_reverse_ba"] or 0),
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

        # Get common pairs across exchanges (cross-quote normalized).
        # Each entry: (norm_pair, {exchange_id: original_pair})
        pairs = get_common_pairs(conn, [e["id"] for e in exchanges])
        log.info(f"Common pairs to analyze: {len(pairs)} (normalized)")

        results = []
        bidirectional_results = []
        round_trip_results = []

        # Check every exchange pair combination
        for exch_a, exch_b in combinations(exchanges, 2):
            for norm_pair, per_exch in pairs:
                pair_a = per_exch.get(exch_a["id"])
                pair_b = per_exch.get(exch_b["id"])
                if pair_a is None or pair_b is None:
                    # This normalized pair isn't tracked on both exchanges in this combo.
                    continue
                # T-139: isolate per-pair failures so one bad query (timeout,
                # transient DB error) doesn't kill the entire nightly report.
                try:
                    result = analyze_pair(
                        conn, exch_a, exch_b, pair_a, pair_b, norm_pair, report_date
                    )
                except Exception as e:
                    log.error(
                        f"analyze_pair failed for {exch_a['name']}/{exch_b['name']} "
                        f"{norm_pair}: {e}"
                    )
                    conn.rollback()
                    continue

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
    """Find trading pairs that are tracked on at least 2 exchanges, with
    cross-quote matching: USD/USDT/USDC quote variants are folded together
    so e.g. DOGE/USD on dYdX and DOGE/USDT on Toobit count as the same pair.

    Returns a list of (norm_pair, {exchange_id: original_pair}) tuples.
    The original_pair preserves the per-exchange trading symbol so that
    downstream SQL queries filter `WHERE pair = :original_symbol`.
    """
    # T-143: read pair list from orderbook_1min cagg, not raw orderbook_snapshots.
    # The raw table is 28GB and the count-by-pair query took 3+ minutes (T-142
    # observation: 3m19s out of 3m28s wall-clock was this single query). The cagg
    # has ~1440 rows/day per pair-exchange instead of ~120k, so this becomes
    # near-instant. row_count is now "1-min buckets in last 24h" instead of "raw
    # snapshots", but the relative ordering is preserved (more buckets = more
    # liveness), which is all the downstream "most-rows wins" tiebreak needs.
    with conn.cursor() as cur:
        cur.execute("""
            SELECT exchange_id, pair, COUNT(*) AS row_count
            FROM orderbook_1min
            WHERE exchange_id = ANY(%s)
              AND bucket_ts >= NOW() - INTERVAL '1 day'
            GROUP BY exchange_id, pair
        """, (exchange_ids,))
        rows = cur.fetchall()

    # Group by normalized pair → exchange_id → original pair (most-rows wins
    # when one exchange lists multiple variants like both DOGE/USD and DOGE/USDT).
    grouped: dict[str, dict[int, tuple[str, int]]] = {}
    for exch_id, original_pair, row_count in rows:
        norm = normalize_pair_quote(original_pair)
        per_exch = grouped.setdefault(norm, {})
        prev = per_exch.get(exch_id)
        if prev is None or row_count > prev[1]:
            per_exch[exch_id] = (original_pair, row_count)

    result = []
    for norm, per_exch in grouped.items():
        if len(per_exch) >= 2:
            result.append((norm, {eid: orig for eid, (orig, _) in per_exch.items()}))
    return result


def save_report(conn, report_date, result):
    """Insert or update arb report row (includes round-trip columns).

    `pair` is the normalized form (DOGE/$). `pair_a`/`pair_b` are each
    exchange's original trading symbol (DOGE/USDT, DOGE/USD), needed by
    daily_export.py to re-filter orderbook_snapshots without quote-suffix
    mismatch (T-082).
    """
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO arb_reports (
                report_date, exchange_a_id, exchange_b_id, pair,
                pair_a, pair_b,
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
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (report_date, exchange_a_id, exchange_b_id, pair)
            DO UPDATE SET
                pair_a = EXCLUDED.pair_a,
                pair_b = EXCLUDED.pair_b,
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
            result.get("pair_a"), result.get("pair_b"),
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

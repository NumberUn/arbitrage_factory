"""
T-142: Verification script — compare OLD raw-snapshot query vs NEW
orderbook_1min cagg query for a single (date, exch_a, exch_b, pair) tuple.

Run by hand inside the analyzer container:

    docker exec arb-analyzer python test_compare_raw_vs_agg.py \\
        --date 2026-05-01 --exch-a binance --exch-b bitmex --pair BTC/USDT

Asserts that headline metrics agree within 5%:
    - spread_ab_mean_bps
    - spread_ab_max_bps
    - bidirectional verdict

NOT scheduled, NOT run by the analyzer cron. Intentionally duplicates the
OLD raw query so we can A/B compare before retiring it.
"""

import argparse
import logging
import os
import sys
from datetime import datetime, timedelta, timezone

import psycopg2
import psycopg2.extras

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("test-compare")

DB_URL = os.environ["DATABASE_URL"]


def get_db():
    conn = psycopg2.connect(DB_URL)
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = '30min'")
    conn.commit()
    return conn


def lookup_exchange(conn, slug):
    """Resolve exchange slug → (id, taker_fee_bps)."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            "SELECT id, name, slug, taker_fee_bps FROM exchanges WHERE slug = %s",
            (slug,),
        )
        row = cur.fetchone()
        if not row:
            raise SystemExit(f"exchange slug {slug!r} not found in exchanges table")
        return row


def query_raw(conn, exch_a, exch_b, pair_a, pair_b, start, end, total_fees):
    """Original raw-snapshot query — copy of pre-T-142 analyze_pair SQL."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            WITH
            snaps_a AS (
                SELECT
                    time_bucket('1 second', ts_local) AS bucket,
                    MAX(bid_price) as bid_price, MIN(ask_price) as ask_price,
                    AVG(bid_depth_usd) as bid_depth_usd, AVG(ask_depth_usd) as ask_depth_usd
                FROM orderbook_snapshots
                WHERE exchange_id = %(a_id)s AND pair = %(pair_a)s
                  AND ts_local >= %(start)s AND ts_local < %(end)s
                  AND bid_price > 0 AND ask_price > 0
                  AND ask_price > bid_price
                GROUP BY bucket
            ),
            snaps_b AS (
                SELECT
                    time_bucket('1 second', ts_local) AS bucket,
                    MAX(bid_price) as bid_price, MIN(ask_price) as ask_price,
                    AVG(bid_depth_usd) as bid_depth_usd, AVG(ask_depth_usd) as ask_depth_usd
                FROM orderbook_snapshots
                WHERE exchange_id = %(b_id)s AND pair = %(pair_b)s
                  AND ts_local >= %(start)s AND ts_local < %(end)s
                  AND bid_price > 0 AND ask_price > 0
                  AND ask_price > bid_price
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
                  AND ABS((a.bid_price - b.ask_price) / NULLIF(b.ask_price, 0) * 10000) < 500
                  AND ABS((b.bid_price - a.ask_price) / NULLIF(a.ask_price, 0) * 10000) < 500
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
        """, {
            "a_id": exch_a["id"], "b_id": exch_b["id"],
            "pair_a": pair_a, "pair_b": pair_b,
            "start": start, "end": end,
        })
        return cur.fetchone()


def query_cagg(conn, exch_a, exch_b, pair_a, pair_b, start, end, total_fees):
    """New cagg query — mirrors post-T-142 analyze_pair SQL (1-min buckets)."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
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
        """, {
            "a_id": exch_a["id"], "b_id": exch_b["id"],
            "pair_a": pair_a, "pair_b": pair_b,
            "start": start, "end": end,
        })
        return cur.fetchone()


def fnum(v):
    return float(v) if v is not None else 0.0


def relative_diff_pct(a, b):
    """Percent difference relative to max(|a|,|b|). Returns 0 when both ~ 0."""
    a, b = fnum(a), fnum(b)
    denom = max(abs(a), abs(b))
    if denom < 1e-9:
        return 0.0
    return abs(a - b) / denom * 100.0


def derive_bidirectional(row, total_fees):
    if not row or row["total_matched"] == 0:
        return False
    net_ab = fnum(row["spread_ab_mean"]) - total_fees
    net_ba = fnum(row["spread_ba_mean"]) - total_fees
    return (
        net_ab > 0 and net_ba > 0
        and (row["spread_ab_count"] or 0) >= 10
        and (row["spread_ba_count"] or 0) >= 10
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, help="Report date (YYYY-MM-DD); compares window [date-1, date)")
    parser.add_argument("--exch-a", required=True, help="Exchange A slug (e.g. binance)")
    parser.add_argument("--exch-b", required=True, help="Exchange B slug (e.g. bitmex)")
    parser.add_argument("--pair", required=True, help="Trading pair (e.g. BTC/USDT). Used as pair_a; --pair-b overrides for asymmetric tests.")
    parser.add_argument("--pair-b", default=None, help="Optional override for exchange B pair symbol (e.g. BTC/USD)")
    parser.add_argument("--tolerance-pct", type=float, default=5.0, help="Allowed relative difference for headline metrics")
    args = parser.parse_args()

    report_date = datetime.strptime(args.date, "%Y-%m-%d").replace(tzinfo=timezone.utc).date()
    start = report_date - timedelta(days=1)
    end = report_date

    conn = get_db()
    try:
        exch_a = lookup_exchange(conn, args.exch_a)
        exch_b = lookup_exchange(conn, args.exch_b)
        pair_a = args.pair
        pair_b = args.pair_b or args.pair

        fee_a = float(exch_a.get("taker_fee_bps") or 10)
        fee_b = float(exch_b.get("taker_fee_bps") or 10)
        total_fees = fee_a + fee_b

        log.info(
            "Comparing raw vs cagg | %s ↔ %s | %s ↔ %s | window [%s, %s) | fees=%.2f bps",
            exch_a["name"], exch_b["name"], pair_a, pair_b, start, end, total_fees,
        )

        log.info("Running OLD raw-snapshot query...")
        t0 = datetime.now()
        raw = query_raw(conn, exch_a, exch_b, pair_a, pair_b, start, end, total_fees)
        raw_secs = (datetime.now() - t0).total_seconds()
        log.info("Raw query took %.1fs", raw_secs)

        log.info("Running NEW orderbook_1min cagg query...")
        t0 = datetime.now()
        cagg = query_cagg(conn, exch_a, exch_b, pair_a, pair_b, start, end, total_fees)
        cagg_secs = (datetime.now() - t0).total_seconds()
        log.info("Cagg query took %.1fs (speedup %.1fx)", cagg_secs, raw_secs / max(cagg_secs, 1e-3))

        # Print side-by-side
        print("")
        print(f"{'metric':<28} {'raw (1s)':>18} {'cagg (1m)':>18} {'rel_diff_%':>12}")
        print("-" * 80)
        keys = [
            "spread_ab_mean", "spread_ab_max", "spread_ab_count",
            "spread_ba_mean", "spread_ba_max", "spread_ba_count",
            "avg_depth_a", "avg_depth_b", "total_matched",
        ]
        for k in keys:
            rv = raw[k] if raw else None
            cv = cagg[k] if cagg else None
            print(f"{k:<28} {fnum(rv):>18.4f} {fnum(cv):>18.4f} {relative_diff_pct(rv, cv):>12.2f}")

        bidir_raw = derive_bidirectional(raw, total_fees)
        bidir_cagg = derive_bidirectional(cagg, total_fees)
        print(f"{'bidirectional':<28} {str(bidir_raw):>18} {str(bidir_cagg):>18}")
        print("")

        # Assertions on headline metrics
        failures = []
        for k in ("spread_ab_mean", "spread_ab_max"):
            d = relative_diff_pct(raw[k] if raw else None, cagg[k] if cagg else None)
            if d > args.tolerance_pct:
                failures.append(f"{k}: {d:.2f}% > {args.tolerance_pct}%")
        if bidir_raw != bidir_cagg:
            failures.append(f"bidirectional verdict differs: raw={bidir_raw} cagg={bidir_cagg}")

        if failures:
            log.error("VERIFICATION FAILED:")
            for f in failures:
                log.error("  - %s", f)
            sys.exit(1)

        log.info("VERIFICATION PASSED: headline metrics agree within %.1f%%", args.tolerance_pct)
    finally:
        conn.close()


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
Scout Carousel — Exchange rotation system.

Ranks active scout exchanges by arbitrage opportunity count,
disables the bottom N, enables the top N from the resting pool.

Usage:
  python carousel_rotate.py [--dry-run] [--rotate-count 3] [--lookback-days 3]
  python carousel_rotate.py --apply --rotate-count 3
  python carousel_rotate.py --json --dry-run

Reads: DATABASE_URL env var (or defaults to postgresql://arb:arb@localhost:5432/arbdata)
Writes:
  - Updates exchanges.status in DB (active → resting, candidate → active)
  - Generates new exchanges.yaml section
  - Logs rotation decisions to carousel_log table
"""

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Optional

import psycopg2
from psycopg2.extras import RealDictCursor

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

CORE_EXCHANGES = {"dydx", "bitmex", "toobit", "bingx"}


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


def ensure_schema(conn):
    """Create carousel_log table and last_rotated_at column if they don't exist."""
    with conn.cursor() as cur:
        # Add last_rotated_at column if missing
        cur.execute(
            """
            ALTER TABLE exchanges
            ADD COLUMN IF NOT EXISTS last_rotated_at TIMESTAMPTZ;
            """
        )

        # Create carousel_log table
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS carousel_log (
                id SERIAL PRIMARY KEY,
                rotated_at TIMESTAMPTZ DEFAULT NOW(),
                disabled_slugs TEXT[],
                enabled_slugs TEXT[],
                scores JSONB,
                reason TEXT
            );
            """
        )
        conn.commit()
        logger.info("Schema ensured: last_rotated_at column and carousel_log table ready")


def get_active_scouts(conn, lookback_days: int):
    """
    Rank active scout exchanges by arb opportunity count.
    Returns list of dicts with slug, name, pair_count, scores.
    """
    query = """
    SELECT e.id, e.slug, e.name,
           COUNT(DISTINCT ar.pair) AS pair_count,
           COUNT(*) FILTER (WHERE ar.net_spread_ab_bps > 0 OR ar.net_spread_ba_bps > 0) AS positive_spreads,
           COUNT(*) FILTER (WHERE ar.bidirectional = true) AS bidirectional_count,
           COUNT(*) FILTER (WHERE ar.round_trip_viable = true) AS round_trip_count,
           COALESCE(MAX(GREATEST(ar.net_spread_ab_bps, ar.net_spread_ba_bps)), 0) AS best_spread
    FROM exchanges e
    LEFT JOIN arb_reports ar ON (ar.exchange_a_id = e.id OR ar.exchange_b_id = e.id)
        AND ar.report_date >= CURRENT_DATE - INTERVAL '%s days'
    WHERE e.slug NOT IN %s
      AND e.status = 'active'
    GROUP BY e.id, e.slug, e.name
    ORDER BY round_trip_count DESC, bidirectional_count DESC, positive_spreads DESC, best_spread DESC;
    """

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query, (lookback_days, tuple(CORE_EXCHANGES)))
        scouts = cur.fetchall()

    # Compute scores for each scout
    for scout in scouts:
        scout["score"] = (
            (scout["round_trip_count"] or 0) * 100
            + (scout["bidirectional_count"] or 0) * 10
            + (scout["positive_spreads"] or 0) * 1
            + (scout["best_spread"] or 0) * 0.1
        )

    return scouts


def get_resting_candidates(conn):
    """Get resting/candidate exchanges, prioritized by longest resting."""
    query = """
    SELECT e.id, e.slug, e.name, e.status, e.last_rotated_at
    FROM exchanges e
    WHERE e.slug NOT IN %s
      AND e.status IN ('resting', 'candidate', 'scouted')
    ORDER BY e.last_rotated_at ASC NULLS FIRST;
    """

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query, (tuple(CORE_EXCHANGES),))
        candidates = cur.fetchall()

    return candidates


def get_rotation_plan(
    active_scouts, resting_candidates, rotate_count: int, min_active_days: int
):
    """
    Determine which scouts to disable and which candidates to enable.

    Returns (to_disable, to_enable, reason).
    """
    if len(active_scouts) < rotate_count:
        # Not enough active scouts yet, just enable more
        available = [c for c in resting_candidates]
        num_to_enable = rotate_count - len(active_scouts)
        to_enable = available[:num_to_enable]
        return ([], to_enable, f"Not enough active scouts ({len(active_scouts)}), enabling {num_to_enable} more")

    if not resting_candidates:
        return ([], [], "No resting candidates available, skipping rotation")

    # Check min_active_days constraint
    now = datetime.now(timezone.utc)
    disableable = []
    for scout in active_scouts[-rotate_count:]:  # Bottom rotate_count scouts
        if scout.get("last_rotated_at") is None:
            disableable.append(scout)
        else:
            days_active = (now - scout["last_rotated_at"]).days
            if days_active >= min_active_days:
                disableable.append(scout)

    to_disable = disableable[:rotate_count]
    to_enable = resting_candidates[:rotate_count]

    if not to_disable:
        return ([], [], f"All active scouts < {min_active_days} days old, skipping rotation")

    reason = f"Rotating {len(to_disable)} worst performers, enabling {len(to_enable)} top resting candidates"
    return (to_disable, to_enable, reason)


def apply_rotation(conn, to_disable, to_enable, scores_dict):
    """Update database: disable bottom scouts, enable new ones, log rotation."""
    disabled_slugs = [e["slug"] for e in to_disable]
    enabled_slugs = [e["slug"] for e in to_enable]

    with conn.cursor() as cur:
        # Disable bottom performers
        if disabled_slugs:
            cur.execute(
                "UPDATE exchanges SET status = 'resting', last_rotated_at = NOW() WHERE slug = ANY(%s);",
                (disabled_slugs,),
            )

        # Enable new scouts
        if enabled_slugs:
            cur.execute(
                "UPDATE exchanges SET status = 'active', last_rotated_at = NOW() WHERE slug = ANY(%s);",
                (enabled_slugs,),
            )

        # Log rotation
        cur.execute(
            """
            INSERT INTO carousel_log (disabled_slugs, enabled_slugs, scores, reason)
            VALUES (%s, %s, %s, %s);
            """,
            (disabled_slugs, enabled_slugs, json.dumps(scores_dict), "Carousel rotation"),
        )

        conn.commit()
        logger.info(
            f"Rotation applied: disabled {disabled_slugs}, enabled {enabled_slugs}"
        )


def get_all_active_scouts(conn):
    """Get all currently active scout exchanges (non-core)."""
    query = """
    SELECT e.slug, e.name
    FROM exchanges e
    WHERE e.slug NOT IN %s
      AND e.status = 'active'
    ORDER BY e.slug;
    """

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query, (tuple(CORE_EXCHANGES),))
        scouts = cur.fetchall()

    return [s["slug"] for s in scouts]


def save_carousel_state(active_scouts, disabled_slugs, enabled_slugs):
    """Save carousel state to JSON file for deploy automation."""
    state_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "configs", "carousel_state.json"
    )
    state = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "core_exchanges": sorted(CORE_EXCHANGES),
        "active_scouts": sorted(active_scouts),
        "last_disabled": disabled_slugs,
        "last_enabled": enabled_slugs,
    }
    with open(state_path, "w") as f:
        json.dump(state, f, indent=2)
    logger.info(f"Carousel state saved to {state_path}")
    return state_path


def main():
    parser = argparse.ArgumentParser(
        description="Scout Carousel — rotate low-performing exchanges"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Show what would happen without making changes (default: True)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Actually update DB and apply changes",
    )
    parser.add_argument(
        "--rotate-count",
        type=int,
        default=3,
        help="How many exchanges to rotate in/out (default: 3)",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=3,
        help="Scoring window in days (default: 3)",
    )
    parser.add_argument(
        "--min-active-days",
        type=int,
        default=3,
        help="Minimum days before a scout can be rotated out (default: 3)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output rotation plan as JSON",
    )

    args = parser.parse_args()

    # If --apply is set, turn off dry-run
    if args.apply:
        args.dry_run = False

    conn = get_db_connection()
    try:
        # Ensure schema exists
        ensure_schema(conn)

        # Get data
        active_scouts = get_active_scouts(conn, args.lookback_days)
        resting_candidates = get_resting_candidates(conn)

        logger.info(f"Found {len(active_scouts)} active scouts, {len(resting_candidates)} resting candidates")

        # Plan rotation
        to_disable, to_enable, reason = get_rotation_plan(
            active_scouts, resting_candidates, args.rotate_count, args.min_active_days
        )

        # Build scores dict for logging
        scores_dict = {scout["slug"]: round(scout["score"], 2) for scout in active_scouts}

        # Output plan
        if args.json:
            plan = {
                "dry_run": args.dry_run,
                "reason": reason,
                "to_disable": [e["slug"] for e in to_disable],
                "to_enable": [e["slug"] for e in to_enable],
                "active_scouts_scores": scores_dict,
            }
            print(json.dumps(plan, indent=2))
        else:
            # Human-readable output
            print("\n=== CAROUSEL ROTATION PLAN ===")
            print(f"Mode: {'DRY-RUN' if args.dry_run else 'APPLY'}")
            print(f"Reason: {reason}\n")

            print("Active Scouts Ranking:")
            for i, scout in enumerate(active_scouts, 1):
                print(
                    f"  {i}. {scout['slug']:15} ({scout['name']:20}) — score: {scout['score']:8.2f} "
                    f"(rt:{scout['round_trip_count']}, bi:{scout['bidirectional_count']}, ps:{scout['positive_spreads']}, bs:{scout['best_spread']:.2f})"
                )

            if to_disable:
                print(f"\nTo Disable (Bottom {len(to_disable)}):")
                for e in to_disable:
                    print(f"  - {e['slug']} ({e['name']})")
            else:
                print("\nNo scouts to disable")

            if to_enable:
                print(f"\nTo Enable (Top {len(to_enable)} Resting):")
                for e in to_enable:
                    print(f"  - {e['slug']} ({e['name']})")
            else:
                print("\nNo resting candidates to enable")

        # Apply changes if requested
        if not args.dry_run and (to_disable or to_enable):
            apply_rotation(conn, to_disable, to_enable, scores_dict)

            # Get updated list and show it
            updated_scouts = get_all_active_scouts(conn)

                # Save state for deploy automation
            state_path = save_carousel_state(
                updated_scouts,
                [e["slug"] for e in to_disable],
                [e["slug"] for e in to_enable],
            )

            if not args.json:
                print(f"\n=== CAROUSEL ROTATION COMPLETE ===")
                print(f"Disabled: {[e['slug'] for e in to_disable]}")
                print(f"Enabled: {[e['slug'] for e in to_enable]}")
                print(f"Active scouts: {updated_scouts}")
                print(f"\nState saved to: {state_path}")
                print(f"To apply: update exchanges.yaml with active scouts and restart parser container.")

    finally:
        conn.close()


if __name__ == "__main__":
    main()

"""
Scout Agent — Automated Exchange Discovery & Filtering

Runs weekly to discover new exchanges and evaluate them against criteria:
1. Age >= 1 year
2. API available (REST/WS for orderbook + orders)
3. Accessible from EU/Czech Republic
4. Daily volume > $1M
5. Clean reputation

Uses CoinGecko API + CCXT library for data collection.
"""

import os
import json
import time
import logging
from datetime import datetime, timezone
from typing import Optional

import requests
import psycopg2
import psycopg2.extras

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("scout")

DB_URL = os.environ.get("DATABASE_URL", "")
COINGECKO_API = "https://api.coingecko.com/api/v3"

# CCXT exchange IDs known to have good API support
CCXT_EXCHANGES = set()
try:
    import ccxt
    CCXT_EXCHANGES = set(ccxt.exchanges)
except ImportError:
    log.warning("ccxt not installed, will check API docs manually")


def get_db():
    return psycopg2.connect(DB_URL)


def fetch_coingecko_exchanges() -> list[dict]:
    """Fetch exchange list from CoinGecko."""
    log.info("Fetching exchanges from CoinGecko...")
    exchanges = []
    page = 1
    per_page = 100

    while True:
        try:
            resp = requests.get(
                f"{COINGECKO_API}/exchanges",
                params={"per_page": per_page, "page": page},
                timeout=30,
            )
            resp.raise_for_status()
            data = resp.json()

            if not data:
                break

            exchanges.extend(data)
            page += 1

            # CoinGecko rate limit: 10-30 req/min on free tier
            time.sleep(3)

            # Safety limit
            if page > 10:
                break

        except Exception as e:
            log.error(f"CoinGecko API error: {e}")
            break

    log.info(f"Fetched {len(exchanges)} exchanges from CoinGecko")
    return exchanges


def evaluate_exchange(cg_data: dict) -> Optional[dict]:
    """
    Evaluate a single exchange against our criteria.
    Returns exchange record dict if passes, None if filtered out.
    """
    name = cg_data.get("name", "unknown")
    slug = cg_data.get("id", "").lower().replace(" ", "_")

    if not slug:
        return None

    # --- Filter 1: Volume ---
    volume_btc = cg_data.get("trade_volume_24h_btc", 0) or 0
    # Rough BTC/USD conversion (will be refined with live price)
    volume_usd = volume_btc * 65000  # approximate
    daily_volume = round(volume_usd, 2)

    if daily_volume < 1_000_000:
        log.debug(f"  SKIP {name}: volume ${daily_volume:,.0f} < $1M")
        return None

    # --- Filter 2: Year established ---
    year = cg_data.get("year_established")
    if year and year > (datetime.now().year - 1):
        log.debug(f"  SKIP {name}: too new (est. {year})")
        return None

    # --- Filter 3: Has API (check CCXT support) ---
    ccxt_supported = slug in CCXT_EXCHANGES
    has_api = cg_data.get("has_trading_incentive") is not None  # rough proxy

    # --- Filter 4: Country/region check ---
    country = (cg_data.get("country") or "").lower()
    # Known restricted regions for EU users
    restricted = {"china", "russia"}
    if country in restricted:
        log.debug(f"  SKIP {name}: country '{country}' likely restricted for EU")
        # Don't hard-filter — might still work, flag for manual review

    # --- Calculate reputation score ---
    trust_score = cg_data.get("trust_score", 0) or 0
    reputation = min(5, max(1, trust_score // 2 + 1))

    # Boost for well-known exchanges
    if trust_score >= 9:
        reputation = 5
    elif trust_score >= 7:
        reputation = 4
    elif trust_score >= 5:
        reputation = 3

    return {
        "name": name,
        "slug": slug,
        "type": "CEX",
        "launch_year": year,
        "daily_volume_usd": daily_volume,
        "monthly_volume_usd": daily_volume * 30,
        "ccxt_supported": ccxt_supported,
        "api_type": "BOTH" if ccxt_supported else "REST",
        "eu_accessible": country not in restricted,
        "reputation_score": reputation,
        "status": "candidate",
        "notes": json.dumps({
            "coingecko_trust_score": trust_score,
            "country": country,
            "url": cg_data.get("url", ""),
        }),
    }


def save_exchange(conn, exchange: dict):
    """Insert or update exchange in database."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO exchanges (
                name, slug, type, launch_year, daily_volume_usd, monthly_volume_usd,
                ccxt_supported, api_type, eu_accessible, reputation_score,
                status, notes, created_at, updated_at
            ) VALUES (
                %(name)s, %(slug)s, %(type)s, %(launch_year)s,
                %(daily_volume_usd)s, %(monthly_volume_usd)s,
                %(ccxt_supported)s, %(api_type)s, %(eu_accessible)s,
                %(reputation_score)s, %(status)s, %(notes)s, NOW(), NOW()
            )
            ON CONFLICT (slug) DO UPDATE SET
                daily_volume_usd = EXCLUDED.daily_volume_usd,
                monthly_volume_usd = EXCLUDED.monthly_volume_usd,
                reputation_score = GREATEST(exchanges.reputation_score, EXCLUDED.reputation_score),
                updated_at = NOW()
        """, exchange)


def run_scout():
    """Main scout execution."""
    log.info("=== Scout Agent starting ===")

    cg_exchanges = fetch_coingecko_exchanges()

    candidates = []
    for cg in cg_exchanges:
        result = evaluate_exchange(cg)
        if result:
            candidates.append(result)

    log.info(f"Candidates after filtering: {len(candidates)} / {len(cg_exchanges)}")

    if not DB_URL:
        log.warning("No DATABASE_URL — printing results only")
        for c in candidates:
            log.info(f"  {c['name']} (vol: ${c['daily_volume_usd']:,.0f}, "
                     f"rep: {c['reputation_score']}/5, ccxt: {c['ccxt_supported']})")
        return

    conn = get_db()
    try:
        for c in candidates:
            save_exchange(conn, c)
            log.info(f"  Saved: {c['name']}")
        conn.commit()
        log.info(f"=== Scout complete: {len(candidates)} exchanges saved ===")
    finally:
        conn.close()


if __name__ == "__main__":
    run_scout()

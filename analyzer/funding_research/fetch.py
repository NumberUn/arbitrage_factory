"""
Funding-rate historical fetcher (T-073, research).

Pulls 90 days of funding-rate history for BTC/ETH/SOL perpetuals from 8 exchanges
and writes them to TimescaleDB table `funding_rates_historical`.

Idempotent: uses ON CONFLICT DO NOTHING on (exchange, symbol, funding_ts).

DB connection (matches existing analyzer/ pattern):
  - DATABASE_URL  (preferred, e.g. postgres://user:pw@host:5432/db)
  - or POSTGRES_HOST / POSTGRES_PORT / POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB

Each per-exchange fetcher carries the actual endpoint URL and response field
names verified by curl on 2026-04-28 (see CLAUDE.md §8).

Run:
    python3 fetch.py                    # all exchanges, BTC/ETH/SOL, 90 days
    python3 fetch.py --days 1           # smoke test
    python3 fetch.py --exchange binance # single exchange
    python3 fetch.py --dry-run          # log only, no DB writes
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable

import psycopg2
import psycopg2.extras
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("funding_fetch")

REQUEST_SLEEP_S = 0.25       # conservative: 4 req/s
HTTP_TIMEOUT_S = 30
MAX_BACKOFF_S = 60

# Symbols-per-exchange: project-internal names BTC/ETH/SOL → exchange-specific perp ticker.
# All symbols verified against the exchange's funding-history endpoint on 2026-04-28.
SYMBOLS = ["BTC", "ETH", "SOL"]

EXCHANGE_SYMBOLS = {
    "binance":     {"BTC": "BTCUSDT",        "ETH": "ETHUSDT",        "SOL": "SOLUSDT"},
    "bitmex":      {"BTC": "XBTUSD",         "ETH": "ETHUSD",         "SOL": "SOLUSDT"},
    "dydx":        {"BTC": "BTC-USD",        "ETH": "ETH-USD",        "SOL": "SOL-USD"},
    "okx":         {"BTC": "BTC-USDT-SWAP",  "ETH": "ETH-USDT-SWAP",  "SOL": "SOL-USDT-SWAP"},
    "bybit":       {"BTC": "BTCUSDT",        "ETH": "ETHUSDT",        "SOL": "SOLUSDT"},
    "hyperliquid": {"BTC": "BTC",            "ETH": "ETH",            "SOL": "SOL"},
    "toobit":      {"BTC": "BTC-SWAP-USDT",  "ETH": "ETH-SWAP-USDT",  "SOL": "SOL-SWAP-USDT"},
    "bingx":       {"BTC": "BTC-USDT",       "ETH": "ETH-USDT",       "SOL": "SOL-USDT"},
}


# ---------------------------------------------------------------------------
# DB
# ---------------------------------------------------------------------------

def get_db_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if url:
        return url
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    user = os.environ.get("POSTGRES_USER", "postgres")
    pw   = os.environ.get("POSTGRES_PASSWORD", "")
    db   = os.environ.get("POSTGRES_DB", "postgres")
    return f"postgres://{user}:{pw}@{host}:{port}/{db}"


def insert_rows(conn, rows: list[tuple]) -> int:
    """Insert (exchange, symbol, funding_ts, rate, interval_hours) tuples idempotently."""
    if not rows:
        return 0
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO funding_rates_historical
                (exchange, symbol, funding_ts, rate, interval_hours)
            VALUES %s
            ON CONFLICT (exchange, symbol, funding_ts) DO NOTHING
            """,
            rows,
            template="(%s, %s, %s, %s, %s)",
        )
        inserted = cur.rowcount
    conn.commit()
    return inserted


# ---------------------------------------------------------------------------
# HTTP helper with 429 / 5xx exponential backoff
# ---------------------------------------------------------------------------

def http_request(method: str, url: str, **kwargs) -> requests.Response:
    backoff = 1.0
    for attempt in range(6):
        try:
            r = requests.request(method, url, timeout=HTTP_TIMEOUT_S, **kwargs)
        except requests.RequestException as e:
            log.warning(f"  HTTP error {url}: {e} (retry in {backoff:.0f}s)")
            time.sleep(min(backoff, MAX_BACKOFF_S))
            backoff *= 2
            continue
        if r.status_code == 429 or r.status_code >= 500:
            log.warning(f"  HTTP {r.status_code} on {url} (retry in {backoff:.0f}s)")
            time.sleep(min(backoff, MAX_BACKOFF_S))
            backoff *= 2
            continue
        return r
    raise RuntimeError(f"giving up on {url} after retries")


# ---------------------------------------------------------------------------
# Per-exchange fetchers — each returns list[(exchange, symbol_internal, ts, rate, interval_hours)]
# ---------------------------------------------------------------------------

def fetch_binance(symbol_internal: str, sym: str, start_ms: int, end_ms: int):
    """
    Binance USDM perpetuals — funding rate history.

    GET https://fapi.binance.com/fapi/v1/fundingRate
        ?symbol=<symbol>&startTime=<ms>&endTime=<ms>&limit=1000
    Response: list of {"symbol","fundingTime"(ms),"fundingRate"(str),"markPrice"}.
    Funding interval: typically 8h (some pairs 4h).
    Pagination: bump startTime to last fundingTime + 1.
    Verified 2026-04-28: status 200, expected fields present.
    """
    out = []
    cursor = start_ms
    interval_h = 8
    while cursor < end_ms:
        url = "https://fapi.binance.com/fapi/v1/fundingRate"
        r = http_request("GET", url, params={
            "symbol": sym, "startTime": cursor, "endTime": end_ms, "limit": 1000,
        })
        if r.status_code != 200:
            log.warning(f"  binance {sym}: HTTP {r.status_code} {r.text[:200]}")
            break
        data = r.json()
        if not data:
            break
        for it in data:
            ts = datetime.fromtimestamp(int(it["fundingTime"]) / 1000, tz=timezone.utc)
            out.append(("binance", symbol_internal, ts, float(it["fundingRate"]), interval_h))
        last = int(data[-1]["fundingTime"])
        if last <= cursor or len(data) < 1000:
            cursor = last + 1
            if len(data) < 1000:
                break
        else:
            cursor = last + 1
        time.sleep(REQUEST_SLEEP_S)
    return out


def fetch_bitmex(symbol_internal: str, sym: str, start_ms: int, end_ms: int):
    """
    BitMEX — funding history.

    GET https://www.bitmex.com/api/v1/funding
        ?symbol=<sym>&startTime=<iso8601>&count=500&start=<offset>
    Response: list of {"timestamp"(iso),"symbol","fundingInterval"(iso),
                       "fundingRate"(num),"fundingRateDaily"}.
    Funding interval: 8h (`fundingInterval` is an ISO offset from epoch).
    Pagination: increment `start` (offset) by `count`.
    Verified 2026-04-28: status 200, expected fields present.
    """
    out = []
    interval_h = 8
    start_iso = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc).isoformat()
    offset = 0
    while True:
        url = "https://www.bitmex.com/api/v1/funding"
        r = http_request("GET", url, params={
            "symbol": sym, "startTime": start_iso, "count": 500, "start": offset,
        })
        if r.status_code != 200:
            log.warning(f"  bitmex {sym}: HTTP {r.status_code} {r.text[:200]}")
            break
        data = r.json()
        if not data:
            break
        for it in data:
            ts = datetime.fromisoformat(it["timestamp"].replace("Z", "+00:00"))
            if ts.timestamp() * 1000 > end_ms:
                continue
            out.append(("bitmex", symbol_internal, ts, float(it["fundingRate"]), interval_h))
        if len(data) < 500:
            break
        offset += len(data)
        time.sleep(REQUEST_SLEEP_S)
    return out


def fetch_dydx(symbol_internal: str, sym: str, start_ms: int, end_ms: int):
    """
    dYdX v4 indexer — historical funding.

    GET https://indexer.dydx.trade/v4/historicalFunding/<ticker>
        ?limit=100&effectiveBeforeOrAt=<iso8601>
    Response: {"historicalFunding":[{"ticker","rate"(str),"price","effectiveAtHeight",
                                     "effectiveAt"(iso)}, ...]}
    Funding interval: 1h.
    Pagination: walk backwards via effectiveBeforeOrAt = oldest effectiveAt seen.
    Verified 2026-04-28: status 200, expected fields present.
    """
    out = []
    interval_h = 1
    end_iso = datetime.fromtimestamp(end_ms / 1000, tz=timezone.utc).isoformat()
    cursor_iso = end_iso
    while True:
        url = f"https://indexer.dydx.trade/v4/historicalFunding/{sym}"
        r = http_request("GET", url, params={
            "limit": 100, "effectiveBeforeOrAt": cursor_iso,
        })
        if r.status_code != 200:
            log.warning(f"  dydx {sym}: HTTP {r.status_code} {r.text[:200]}")
            break
        data = r.json().get("historicalFunding", [])
        if not data:
            break
        # Track the oldest timestamp in the *raw* response (regardless of whether
        # it falls inside our [start_ms, end_ms] filter); otherwise once we walk
        # past start_ms our cursor stops advancing and we loop forever.
        raw_oldest_ms = min(int(datetime.fromisoformat(it["effectiveAt"].replace("Z", "+00:00")).timestamp() * 1000) for it in data)
        for it in data:
            ts = datetime.fromisoformat(it["effectiveAt"].replace("Z", "+00:00"))
            ts_ms = int(ts.timestamp() * 1000)
            if ts_ms < start_ms or ts_ms > end_ms:
                continue
            out.append(("dydx", symbol_internal, ts, float(it["rate"]), interval_h))
        if raw_oldest_ms <= start_ms or len(data) < 100:
            break
        # Step the cursor strictly older than the oldest record we just got
        cursor_iso = datetime.fromtimestamp((raw_oldest_ms - 1) / 1000, tz=timezone.utc).isoformat()
        time.sleep(REQUEST_SLEEP_S)
    return out


def fetch_okx(symbol_internal: str, sym: str, start_ms: int, end_ms: int):
    """
    OKX — funding rate history.

    GET https://www.okx.com/api/v5/public/funding-rate-history
        ?instId=<inst>&before=<ms>&after=<ms>&limit=100
    Response: {"code":"0","data":[{"fundingRate"(str),"fundingTime"(ms-str),
                                    "instId","realizedRate", ...}]}
    Note OKX uses `before` = newer-than, `after` = older-than (inverted semantics).
    Funding interval: 8h for most pairs (some 4h).
    Pagination: walk older via `after = oldest fundingTime - 1`.
    Verified 2026-04-28: status 200, expected fields present.
    """
    out = []
    interval_h = 8
    cursor_after = end_ms
    while True:
        url = "https://www.okx.com/api/v5/public/funding-rate-history"
        r = http_request("GET", url, params={
            "instId": sym, "after": cursor_after, "limit": 100,
        })
        if r.status_code != 200:
            log.warning(f"  okx {sym}: HTTP {r.status_code} {r.text[:200]}")
            break
        body = r.json()
        if body.get("code") != "0":
            log.warning(f"  okx {sym}: code={body.get('code')} msg={body.get('msg')}")
            break
        data = body.get("data", [])
        if not data:
            break
        raw_oldest_ms = min(int(it["fundingTime"]) for it in data)
        for it in data:
            ts_ms = int(it["fundingTime"])
            if ts_ms < start_ms or ts_ms > end_ms:
                continue
            ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
            rate = float(it.get("realizedRate") or it["fundingRate"])
            out.append(("okx", symbol_internal, ts, rate, interval_h))
        if raw_oldest_ms <= start_ms or len(data) < 100 or raw_oldest_ms >= cursor_after:
            break
        cursor_after = raw_oldest_ms
        time.sleep(REQUEST_SLEEP_S)
    return out


def fetch_bybit(symbol_internal: str, sym: str, start_ms: int, end_ms: int):
    """
    Bybit v5 — linear perp funding history.

    GET https://api.bybit.com/v5/market/funding/history
        ?category=linear&symbol=<sym>&startTime=<ms>&endTime=<ms>&limit=200
    Response: {"retCode":0,"result":{"list":[{"symbol","fundingRate"(str),
                                              "fundingRateTimestamp"(ms-str)}]}}
    Funding interval: 8h.
    The API returns newest-first within a window. To paginate older, shrink endTime.
    Verified 2026-04-28: status 200, expected fields present.
    """
    out = []
    interval_h = 8
    cursor_end = end_ms
    while True:
        url = "https://api.bybit.com/v5/market/funding/history"
        r = http_request("GET", url, params={
            "category": "linear", "symbol": sym,
            "startTime": start_ms, "endTime": cursor_end, "limit": 200,
        })
        if r.status_code != 200:
            log.warning(f"  bybit {sym}: HTTP {r.status_code} {r.text[:200]}")
            break
        body = r.json()
        if body.get("retCode") != 0:
            log.warning(f"  bybit {sym}: retCode={body.get('retCode')} msg={body.get('retMsg')}")
            break
        data = body.get("result", {}).get("list", [])
        if not data:
            break
        raw_oldest_ms = min(int(it["fundingRateTimestamp"]) for it in data)
        for it in data:
            ts_ms = int(it["fundingRateTimestamp"])
            if ts_ms < start_ms or ts_ms > end_ms:
                continue
            ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
            out.append(("bybit", symbol_internal, ts, float(it["fundingRate"]), interval_h))
        if raw_oldest_ms <= start_ms or len(data) < 200 or raw_oldest_ms >= cursor_end:
            break
        cursor_end = raw_oldest_ms - 1
        time.sleep(REQUEST_SLEEP_S)
    return out


def fetch_hyperliquid(symbol_internal: str, coin: str, start_ms: int, end_ms: int):
    """
    Hyperliquid — funding history.

    POST https://api.hyperliquid.xyz/info
        body={"type":"fundingHistory","coin":"<coin>","startTime":<ms>,"endTime":<ms>}
    Response: list of {"coin","fundingRate"(str),"premium"(str),"time"(ms)}.
    Funding interval: 1h.
    Pagination: response is bounded; walk forward by setting startTime = last time + 1.
    Verified 2026-04-28: status 200, expected fields present.
    """
    out = []
    interval_h = 1
    cursor = start_ms
    while cursor < end_ms:
        url = "https://api.hyperliquid.xyz/info"
        r = http_request("POST", url, json={
            "type": "fundingHistory", "coin": coin, "startTime": cursor, "endTime": end_ms,
        })
        if r.status_code != 200:
            log.warning(f"  hyperliquid {coin}: HTTP {r.status_code} {r.text[:200]}")
            break
        data = r.json()
        if not data:
            break
        for it in data:
            ts_ms = int(it["time"])
            ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
            out.append(("hyperliquid", symbol_internal, ts, float(it["fundingRate"]), interval_h))
        last = int(data[-1]["time"])
        if last <= cursor:
            break
        cursor = last + 1
        # Hyperliquid caps each page at ~500 1h points. Continue until we exit the window.
        if len(data) < 100:
            break
        time.sleep(REQUEST_SLEEP_S)
    return out


def fetch_toobit(symbol_internal: str, sym: str, start_ms: int, end_ms: int):
    """
    Toobit — historical funding rate (USDT perpetual).

    GET https://api.toobit.com/api/v1/futures/historyFundingRate?symbol=<sym>&limit=100
    Response: list of {"id","symbol","settleTime"(ms-str),"settleRate"(str),"period":"8H"}.
    Funding interval: 8h (per `period`).
    Pagination: API does not appear to expose a startTime/endTime/from-id filter
    (per docs at toobit-docs.github.io/apidocs/usdt-perpetual/). It returns the most
    recent N records, so we just request limit=1000 and filter client-side. If 90 days
    exceeds what the endpoint returns, we'll see fewer-than-expected rows — log it.
    Verified 2026-04-28: GET .../historyFundingRate returns expected shape; the
    sibling endpoint /api/v1/futures/fundingRate is current-only (per task spec note).
    """
    out = []
    interval_h = 8
    url = "https://api.toobit.com/api/v1/futures/historyFundingRate"
    r = http_request("GET", url, params={"symbol": sym, "limit": 1000})
    if r.status_code != 200:
        log.warning(f"  toobit {sym}: HTTP {r.status_code} {r.text[:200]}")
        return out
    try:
        data = r.json()
    except ValueError:
        log.warning(f"  toobit {sym}: non-JSON body {r.text[:200]}")
        return out
    for it in data:
        try:
            ts_ms = int(it["settleTime"])
        except (KeyError, TypeError, ValueError):
            continue
        if ts_ms < start_ms or ts_ms > end_ms:
            continue
        ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
        out.append(("toobit", symbol_internal, ts, float(it["settleRate"]), interval_h))
    expected_rows = max(1, (end_ms - start_ms) // (1000 * 60 * 60 * interval_h))
    if len(out) < expected_rows * 0.5:
        log.info(f"  toobit {sym}: returned {len(out)} rows (expected ~{expected_rows}) — may be capped server-side")
    return out


def fetch_bingx(symbol_internal: str, sym: str, start_ms: int, end_ms: int):
    """
    BingX — funding rate history.

    GET https://open-api.bingx.com/openApi/swap/v2/quote/fundingRate
        ?symbol=<sym>&startTime=<ms>&limit=1000
    Response: {"code":0,"data":[{"symbol","fundingRate"(str),
                                  "fundingTime"(ms),"markPrice"}]}.
    Funding interval: 8h (per docs at bingx-api.github.io/docs).
    Pagination: bump startTime to last fundingTime + 1. Per docs limit max=1000.
    Verified 2026-04-28: status 200, expected fields present (with `startTime`).
    """
    out = []
    interval_h = 8
    cursor = start_ms
    while cursor < end_ms:
        url = "https://open-api.bingx.com/openApi/swap/v2/quote/fundingRate"
        r = http_request("GET", url, params={
            "symbol": sym, "startTime": cursor, "limit": 1000,
        })
        if r.status_code != 200:
            log.warning(f"  bingx {sym}: HTTP {r.status_code} {r.text[:200]}")
            break
        body = r.json()
        if body.get("code") != 0:
            log.warning(f"  bingx {sym}: code={body.get('code')} msg={body.get('msg')}")
            break
        data = body.get("data", [])
        if not data:
            break
        for it in data:
            ts_ms = int(it["fundingTime"])
            if ts_ms > end_ms:
                continue
            ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
            out.append(("bingx", symbol_internal, ts, float(it["fundingRate"]), interval_h))
        last = int(data[-1]["fundingTime"])
        if last <= cursor or len(data) < 1000:
            cursor = last + 1
            if len(data) < 1000:
                break
        else:
            cursor = last + 1
        time.sleep(REQUEST_SLEEP_S)
    return out


FETCHERS: dict[str, Callable] = {
    "binance":     fetch_binance,
    "bitmex":      fetch_bitmex,
    "dydx":        fetch_dydx,
    "okx":         fetch_okx,
    "bybit":       fetch_bybit,
    "hyperliquid": fetch_hyperliquid,
    "toobit":      fetch_toobit,
    "bingx":       fetch_bingx,
}


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------

def run(days: int, exchanges: Iterable[str], symbols: Iterable[str], dry_run: bool):
    end = datetime.now(tz=timezone.utc)
    start = end - timedelta(days=days)
    start_ms = int(start.timestamp() * 1000)
    end_ms = int(end.timestamp() * 1000)
    log.info(f"Window: {start.isoformat()} → {end.isoformat()} ({days} days)")

    conn = None
    if not dry_run:
        conn = psycopg2.connect(get_db_url())

    total_inserted = 0
    try:
        for exch in exchanges:
            fn = FETCHERS[exch]
            for sym_internal in symbols:
                exch_sym = EXCHANGE_SYMBOLS[exch][sym_internal]
                log.info(f"-- {exch} {sym_internal} ({exch_sym}) --")
                try:
                    rows = fn(sym_internal, exch_sym, start_ms, end_ms)
                except Exception as e:
                    log.error(f"  FAILED {exch} {sym_internal}: {e}")
                    continue
                log.info(f"  fetched {len(rows)} rows")
                if dry_run:
                    if rows:
                        log.info(f"  sample: {rows[0]}")
                    continue
                inserted = insert_rows(conn, rows)
                log.info(f"  inserted {inserted} new rows ({len(rows) - inserted} duplicates)")
                total_inserted += inserted
    finally:
        if conn is not None:
            conn.close()
    log.info(f"=== DONE: {total_inserted} new rows inserted ===")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--exchange", default=None,
                    help=f"single exchange (one of: {','.join(FETCHERS.keys())})")
    ap.add_argument("--symbol", default=None,
                    help=f"single symbol (one of: {','.join(SYMBOLS)})")
    ap.add_argument("--dry-run", action="store_true", help="log only, no DB writes")
    args = ap.parse_args()

    exchanges = [args.exchange] if args.exchange else list(FETCHERS.keys())
    symbols = [args.symbol] if args.symbol else SYMBOLS
    run(args.days, exchanges, symbols, args.dry_run)


if __name__ == "__main__":
    main()

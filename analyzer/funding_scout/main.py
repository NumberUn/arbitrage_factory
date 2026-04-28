"""
Funding-rate live scout (T-078).

Polls the current funding rate + mark price + next-funding timestamp for every
(exchange, canonical_symbol) pair listed in
analyzer/funding_research/universe.py:SYMBOL_UNIVERSE, every 60 seconds.

Writes one row per poll to the TimescaleDB table `funding_rates_live` and then
runs the watchlist alerter (alerter.py) to fire Telegram alerts when a combo
crosses the configured APR threshold.

The 8 exchanges below mirror the historical fetchers in
analyzer/funding_research/fetch.py — endpoints differ (these are CURRENT/last-
period endpoints, not history), but the symbol mapping is identical.

Each per-exchange call's URL + response shape is documented in the docstring
above the corresponding fetcher (see CLAUDE.md §8). All endpoints were verified
by curl on 2026-04-28.

Run:
    python3 main.py             # loop forever, 60s cadence
    python3 main.py --once      # single poll cycle, exit (smoke test)
    python3 main.py --once --dry-run   # poll, print, no DB writes, no alerts
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Optional

import psycopg2
import psycopg2.extras
import requests

# Allow `import funding_research.universe` whether we run from analyzer/ or
# analyzer/funding_scout/.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from funding_research.universe import SYMBOL_UNIVERSE  # noqa: E402

import alerter  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("funding_scout")

POLL_INTERVAL_S = 60
INTRA_EXCHANGE_SLEEP_S = 0.25     # conservative: 4 req/s within a single exchange's symbol list
HTTP_TIMEOUT_S = 15               # short — we only have 60s budget per cycle
MAX_BACKOFF_S = 30

# Per-exchange stagger (seconds within the 60s cycle) so we don't burst any
# single exchange and don't make all calls at the same wall-clock instant.
# Hyperliquid uses one bulk call so it goes first; the rest are spread evenly.
EXCHANGE_STAGGER_S: dict[str, int] = {
    "hyperliquid": 0,
    "binance":     5,
    "bitmex":      10,
    "dydx":        20,    # one HTTP call per symbol — start earlier
    "okx":         30,
    "bybit":       35,
    "toobit":      45,
    "bingx":       50,
}


@dataclass
class FundingPoll:
    """Result of a single (exchange, canonical_symbol) poll."""
    exchange: str
    symbol: str                       # canonical (BTC, ETH, POL, ...)
    polled_at: datetime
    current_rate: float
    interval_hours: int
    next_funding_ts: Optional[datetime]
    mark_price: Optional[float]
    predicted_rate: Optional[float]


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


def insert_polls(conn, polls: list[FundingPoll]) -> int:
    if not polls:
        return 0
    rows = [
        (p.exchange, p.symbol, p.polled_at, p.current_rate, p.interval_hours,
         p.next_funding_ts, p.mark_price, p.predicted_rate)
        for p in polls
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO funding_rates_live
                (exchange, symbol, polled_at, current_rate, interval_hours,
                 next_funding_ts, mark_price, predicted_rate)
            VALUES %s
            ON CONFLICT (exchange, symbol, polled_at) DO NOTHING
            """,
            rows,
            template="(%s, %s, %s, %s, %s, %s, %s, %s)",
        )
        inserted = cur.rowcount
    conn.commit()
    return inserted


# ---------------------------------------------------------------------------
# HTTP helper with 429 / 5xx exponential backoff
# ---------------------------------------------------------------------------

def http_request(method: str, url: str, **kwargs) -> Optional[requests.Response]:
    """Return Response or None on terminal failure. Caller decides whether to skip."""
    backoff = 1.0
    for _ in range(4):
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
    return None


def _ms_to_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)


# ---------------------------------------------------------------------------
# Per-exchange pollers — each returns list[FundingPoll]
#
# Each function is responsible for picking up the right canonical→exchange
# symbols from SYMBOL_UNIVERSE for its exchange and producing 1 FundingPoll
# per listed symbol. A failure on a single symbol logs and continues; a
# terminal failure of the whole exchange returns [] (the cycle still runs).
# ---------------------------------------------------------------------------

def _symbols_for_exchange(exch: str) -> list[tuple[str, str]]:
    """Return [(canonical, exchange_symbol)] for symbols listed on `exch`."""
    return [
        (canon, mp[exch]) for canon, mp in SYMBOL_UNIVERSE.items() if exch in mp
    ]


def poll_binance(now: datetime) -> list[FundingPoll]:
    """
    Binance USDM — premium-index endpoint returns current funding for ALL pairs
    in one call, so we make a single HTTP request and filter.

    GET https://fapi.binance.com/fapi/v1/premiumIndex
    Response (per pair, when called without symbol):
      [{"symbol":"BTCUSDT","markPrice":"...","indexPrice":"...",
        "lastFundingRate":"0.00000642","nextFundingTime":1777392000000,
        "interestRate":"...","time":...}, ...]
    Funding interval: 8h for most USDM pairs.
    Verified 2026-04-28: status 200, fields present.
    """
    url = "https://fapi.binance.com/fapi/v1/premiumIndex"
    r = http_request("GET", url)
    if r is None or r.status_code != 200:
        log.warning(f"  binance: poll failed (status={getattr(r,'status_code',None)})")
        return []
    by_sym = {it["symbol"]: it for it in r.json()}
    out: list[FundingPoll] = []
    for canon, exch_sym in _symbols_for_exchange("binance"):
        it = by_sym.get(exch_sym)
        if it is None:
            continue
        try:
            out.append(FundingPoll(
                exchange="binance",
                symbol=canon,
                polled_at=now,
                current_rate=float(it["lastFundingRate"]),
                interval_hours=8,
                next_funding_ts=_ms_to_dt(it["nextFundingTime"]) if it.get("nextFundingTime") else None,
                mark_price=float(it["markPrice"]) if it.get("markPrice") else None,
                predicted_rate=None,
            ))
        except (KeyError, TypeError, ValueError) as e:
            log.warning(f"  binance {exch_sym}: parse error {e}")
    return out


def poll_bitmex(now: datetime) -> list[FundingPoll]:
    """
    BitMEX — instrument endpoint exposes current funding state.

    GET https://www.bitmex.com/api/v1/instrument?symbol=<sym>
    Response (list with 1 item):
      [{"symbol":"XBTUSD","fundingRate":-7.2e-05,"indicativeFundingRate":1e-05,
        "fundingTimestamp":"2026-04-28T20:00:00.000Z",  // NEXT funding time
        "fundingInterval":"2000-01-01T08:00:00.000Z",   // ISO offset; 8h here
        "markPrice":76189.57, ...}]
    Funding interval: parsed from `fundingInterval` (typically 8h).
    Note: the docs call `fundingTimestamp` "the next funding time" — confirmed
    by curl response at 12:00 UTC showing 20:00 UTC.
    Verified 2026-04-28: status 200, fields present.
    """
    out: list[FundingPoll] = []
    for canon, exch_sym in _symbols_for_exchange("bitmex"):
        url = "https://www.bitmex.com/api/v1/instrument"
        r = http_request("GET", url, params={"symbol": exch_sym})
        if r is None or r.status_code != 200:
            log.warning(f"  bitmex {exch_sym}: HTTP {getattr(r,'status_code',None)}")
            time.sleep(INTRA_EXCHANGE_SLEEP_S)
            continue
        try:
            data = r.json()
            if not data:
                continue
            it = data[0]
            # fundingInterval is an ISO datetime offset from epoch — extract the hour-of-day component.
            interval_h = 8
            fi = it.get("fundingInterval")
            if fi:
                try:
                    fi_dt = datetime.fromisoformat(fi.replace("Z", "+00:00"))
                    interval_h = fi_dt.hour or 8
                except ValueError:
                    pass
            next_ts = None
            ft = it.get("fundingTimestamp")
            if ft:
                next_ts = datetime.fromisoformat(ft.replace("Z", "+00:00"))
            out.append(FundingPoll(
                exchange="bitmex",
                symbol=canon,
                polled_at=now,
                current_rate=float(it["fundingRate"]),
                interval_hours=interval_h,
                next_funding_ts=next_ts,
                mark_price=float(it["markPrice"]) if it.get("markPrice") is not None else None,
                predicted_rate=float(it["indicativeFundingRate"]) if it.get("indicativeFundingRate") is not None else None,
            ))
        except (KeyError, TypeError, ValueError) as e:
            log.warning(f"  bitmex {exch_sym}: parse error {e}")
        time.sleep(INTRA_EXCHANGE_SLEEP_S)
    return out


def poll_dydx(now: datetime) -> list[FundingPoll]:
    """
    dYdX v4 indexer — perpetualMarkets returns current funding state.

    GET https://indexer.dydx.trade/v4/perpetualMarkets
    Response: {"markets":{"BTC-USD":{"ticker":"BTC-USD","oraclePrice":"...",
                                       "nextFundingRate":"-0.00007863",
                                       ...}, "ETH-USD":{...}, ...}}
    Funding interval: 1h (dYdX v4 crystallizes hourly).
    `nextFundingRate` is the rate that will apply at the next 1h boundary; we
    store it as `current_rate` (it's the most actionable value the indexer
    exposes — there's no separate "last realized rate" for the live endpoint).
    `oraclePrice` ≈ mark.
    Next-funding-ts: NOT exposed by this endpoint — left NULL.
    Verified 2026-04-28: status 200, fields present.
    """
    url = "https://indexer.dydx.trade/v4/perpetualMarkets"
    r = http_request("GET", url)
    if r is None or r.status_code != 200:
        log.warning(f"  dydx: poll failed (status={getattr(r,'status_code',None)})")
        return []
    markets = r.json().get("markets", {})
    out: list[FundingPoll] = []
    for canon, exch_sym in _symbols_for_exchange("dydx"):
        m = markets.get(exch_sym)
        if m is None:
            continue
        try:
            out.append(FundingPoll(
                exchange="dydx",
                symbol=canon,
                polled_at=now,
                current_rate=float(m["nextFundingRate"]),
                interval_hours=1,
                next_funding_ts=None,
                mark_price=float(m["oraclePrice"]) if m.get("oraclePrice") else None,
                predicted_rate=None,
            ))
        except (KeyError, TypeError, ValueError) as e:
            log.warning(f"  dydx {exch_sym}: parse error {e}")
    return out


def poll_okx(now: datetime) -> list[FundingPoll]:
    """
    OKX — current funding rate per instId.

    GET https://www.okx.com/api/v5/public/funding-rate?instId=<inst>
    Response: {"code":"0","data":[{"instId":"BTC-USDT-SWAP",
                                    "fundingRate":"-0.0000185803",
                                    "nextFundingRate":"",
                                    "fundingTime":"1777392000000",
                                    "nextFundingTime":"1777420800000",
                                    "premium":"-0.0004965941",
                                    "method":"current_period", ...}]}
    Funding interval: 8h (most pairs).
    `fundingTime` = NEXT funding time (per docs: time when the next funding
    will be settled).
    Verified 2026-04-28: status 200, fields present.
    """
    out: list[FundingPoll] = []
    for canon, exch_sym in _symbols_for_exchange("okx"):
        url = "https://www.okx.com/api/v5/public/funding-rate"
        r = http_request("GET", url, params={"instId": exch_sym})
        if r is None or r.status_code != 200:
            log.warning(f"  okx {exch_sym}: HTTP {getattr(r,'status_code',None)}")
            time.sleep(INTRA_EXCHANGE_SLEEP_S)
            continue
        try:
            body = r.json()
            if body.get("code") != "0":
                log.warning(f"  okx {exch_sym}: code={body.get('code')} msg={body.get('msg')}")
                time.sleep(INTRA_EXCHANGE_SLEEP_S)
                continue
            data = body.get("data", [])
            if not data:
                time.sleep(INTRA_EXCHANGE_SLEEP_S)
                continue
            it = data[0]
            next_ts = _ms_to_dt(it["fundingTime"]) if it.get("fundingTime") else None
            predicted = float(it["nextFundingRate"]) if it.get("nextFundingRate") else None
            out.append(FundingPoll(
                exchange="okx",
                symbol=canon,
                polled_at=now,
                current_rate=float(it["fundingRate"]),
                interval_hours=8,
                next_funding_ts=next_ts,
                mark_price=None,            # not exposed by this endpoint
                predicted_rate=predicted,
            ))
        except (KeyError, TypeError, ValueError) as e:
            log.warning(f"  okx {exch_sym}: parse error {e}")
        time.sleep(INTRA_EXCHANGE_SLEEP_S)
    return out


def poll_bybit(now: datetime) -> list[FundingPoll]:
    """
    Bybit v5 — tickers endpoint returns current funding for ALL linear pairs in
    one call.

    GET https://api.bybit.com/v5/market/tickers?category=linear
    Response: {"retCode":0,"result":{"list":[{"symbol":"BTCUSDT",
                                                "fundingRate":"-0.00005282",
                                                "nextFundingTime":"1777392000000",
                                                "fundingIntervalHour":"8",
                                                "markPrice":"76163.60", ...}]}}
    Funding interval: per-symbol via `fundingIntervalHour`.
    Verified 2026-04-28: status 200, fields present.
    """
    url = "https://api.bybit.com/v5/market/tickers"
    r = http_request("GET", url, params={"category": "linear"})
    if r is None or r.status_code != 200:
        log.warning(f"  bybit: poll failed (status={getattr(r,'status_code',None)})")
        return []
    body = r.json()
    if body.get("retCode") != 0:
        log.warning(f"  bybit: retCode={body.get('retCode')} msg={body.get('retMsg')}")
        return []
    by_sym = {it["symbol"]: it for it in body.get("result", {}).get("list", [])}
    out: list[FundingPoll] = []
    for canon, exch_sym in _symbols_for_exchange("bybit"):
        it = by_sym.get(exch_sym)
        if it is None:
            continue
        try:
            interval_h = int(it.get("fundingIntervalHour") or 8)
            next_ts = _ms_to_dt(it["nextFundingTime"]) if it.get("nextFundingTime") else None
            out.append(FundingPoll(
                exchange="bybit",
                symbol=canon,
                polled_at=now,
                current_rate=float(it["fundingRate"]),
                interval_hours=interval_h,
                next_funding_ts=next_ts,
                mark_price=float(it["markPrice"]) if it.get("markPrice") else None,
                predicted_rate=None,
            ))
        except (KeyError, TypeError, ValueError) as e:
            log.warning(f"  bybit {exch_sym}: parse error {e}")
    return out


def poll_hyperliquid(now: datetime) -> list[FundingPoll]:
    """
    Hyperliquid — single bulk call returns funding + mark for every coin.

    POST https://api.hyperliquid.xyz/info  body={"type":"metaAndAssetCtxs"}
    Response: [meta, assetCtxs] — assetCtxs[i] is paired with meta.universe[i]
      meta.universe[i] = {"name":"BTC", ...}
      assetCtxs[i]     = {"funding":"-0.0000022702", "premium":"-0.0003845",
                           "markPx":"76159.0", "oraclePx":"76198.0", ...}
    Funding interval: 1h (every Hyperliquid perp).
    Next-funding-ts: NOT exposed; left NULL.
    Verified 2026-04-28: POL is at index 142, kPEPE at 15 (universe is large &
    mostly small-caps; we only consume our SYMBOL_UNIVERSE entries).
    """
    url = "https://api.hyperliquid.xyz/info"
    r = http_request("POST", url, json={"type": "metaAndAssetCtxs"})
    if r is None or r.status_code != 200:
        log.warning(f"  hyperliquid: poll failed (status={getattr(r,'status_code',None)})")
        return []
    try:
        meta, asset_ctxs = r.json()
    except (ValueError, TypeError) as e:
        log.warning(f"  hyperliquid: non-tuple body {e}")
        return []
    name_to_idx = {u["name"]: i for i, u in enumerate(meta.get("universe", []))}
    out: list[FundingPoll] = []
    for canon, coin in _symbols_for_exchange("hyperliquid"):
        idx = name_to_idx.get(coin)
        if idx is None or idx >= len(asset_ctxs):
            continue
        ctx = asset_ctxs[idx]
        try:
            out.append(FundingPoll(
                exchange="hyperliquid",
                symbol=canon,
                polled_at=now,
                current_rate=float(ctx["funding"]),
                interval_hours=1,
                next_funding_ts=None,
                mark_price=float(ctx["markPx"]) if ctx.get("markPx") else None,
                predicted_rate=float(ctx["premium"]) if ctx.get("premium") else None,
            ))
        except (KeyError, TypeError, ValueError) as e:
            log.warning(f"  hyperliquid {coin}: parse error {e}")
    return out


def poll_toobit(now: datetime) -> list[FundingPoll]:
    """
    Toobit — current funding rate (per docs at toobit-docs.github.io).

    GET https://api.toobit.com/api/v1/futures/fundingRate
    Without `symbol`, returns ALL perp funding rates in one call.
    Response (list): [{"symbol":"BTC-SWAP-USDT","rate":"0.0000132647",
                       "period":"8H","nextFundingTime":"1777392000000",
                       "interest":"0.0001",
                       "fundingRateCap":"0.003","fundingRateFloor":"-0.003"}]
    Funding interval: parsed from `period` (e.g. "8H" → 8).
    Mark price + predicted: not exposed by this endpoint.
    Verified 2026-04-28: status 200, fields present.
    """
    url = "https://api.toobit.com/api/v1/futures/fundingRate"
    r = http_request("GET", url)
    if r is None or r.status_code != 200:
        log.warning(f"  toobit: poll failed (status={getattr(r,'status_code',None)})")
        return []
    try:
        data = r.json()
    except ValueError:
        log.warning(f"  toobit: non-JSON body {r.text[:200]}")
        return []
    by_sym = {it["symbol"]: it for it in data if isinstance(it, dict) and "symbol" in it}
    out: list[FundingPoll] = []
    for canon, exch_sym in _symbols_for_exchange("toobit"):
        it = by_sym.get(exch_sym)
        if it is None:
            continue
        try:
            period = str(it.get("period", "8H")).rstrip("Hh")
            interval_h = int(period) if period.isdigit() else 8
            next_ts = _ms_to_dt(it["nextFundingTime"]) if it.get("nextFundingTime") else None
            out.append(FundingPoll(
                exchange="toobit",
                symbol=canon,
                polled_at=now,
                current_rate=float(it["rate"]),
                interval_hours=interval_h,
                next_funding_ts=next_ts,
                mark_price=None,
                predicted_rate=None,
            ))
        except (KeyError, TypeError, ValueError) as e:
            log.warning(f"  toobit {exch_sym}: parse error {e}")
    return out


def poll_bingx(now: datetime) -> list[FundingPoll]:
    """
    BingX — premium-index returns current funding for one swap pair at a time.

    GET https://open-api.bingx.com/openApi/swap/v2/quote/premiumIndex?symbol=<sym>
    Response: {"code":0,"msg":"","data":{"symbol":"BTC-USDT",
                                          "markPrice":"76127.6",
                                          "indexPrice":"76156.6",
                                          "lastFundingRate":"-0.00005300",
                                          "nextFundingTime":1777392000000,
                                          "fundingIntervalHours":8, ...}}
    Funding interval: per-symbol via `fundingIntervalHours`.
    Verified 2026-04-28: status 200, fields present.
    """
    out: list[FundingPoll] = []
    for canon, exch_sym in _symbols_for_exchange("bingx"):
        url = "https://open-api.bingx.com/openApi/swap/v2/quote/premiumIndex"
        r = http_request("GET", url, params={"symbol": exch_sym})
        if r is None or r.status_code != 200:
            log.warning(f"  bingx {exch_sym}: HTTP {getattr(r,'status_code',None)}")
            time.sleep(INTRA_EXCHANGE_SLEEP_S)
            continue
        try:
            body = r.json()
            if body.get("code") != 0:
                log.warning(f"  bingx {exch_sym}: code={body.get('code')} msg={body.get('msg')}")
                time.sleep(INTRA_EXCHANGE_SLEEP_S)
                continue
            d = body.get("data") or {}
            interval_h = int(d.get("fundingIntervalHours") or 8)
            next_ts = _ms_to_dt(d["nextFundingTime"]) if d.get("nextFundingTime") else None
            out.append(FundingPoll(
                exchange="bingx",
                symbol=canon,
                polled_at=now,
                current_rate=float(d["lastFundingRate"]),
                interval_hours=interval_h,
                next_funding_ts=next_ts,
                mark_price=float(d["markPrice"]) if d.get("markPrice") else None,
                predicted_rate=None,
            ))
        except (KeyError, TypeError, ValueError) as e:
            log.warning(f"  bingx {exch_sym}: parse error {e}")
        time.sleep(INTRA_EXCHANGE_SLEEP_S)
    return out


POLLERS: dict[str, Callable[[datetime], list[FundingPoll]]] = {
    "binance":     poll_binance,
    "bitmex":      poll_bitmex,
    "dydx":        poll_dydx,
    "okx":         poll_okx,
    "bybit":       poll_bybit,
    "hyperliquid": poll_hyperliquid,
    "toobit":      poll_toobit,
    "bingx":       poll_bingx,
}


# ---------------------------------------------------------------------------
# Cycle driver
# ---------------------------------------------------------------------------

def run_cycle(conn, dry_run: bool) -> int:
    """
    Run one staggered poll across all 8 exchanges. Returns rows inserted.

    Stagger: each exchange has a fixed offset within the 60s window. We compute
    each offset relative to the cycle's start, sleep until that offset, then
    invoke the exchange's poller. A slow exchange can push later ones past
    their nominal slot, but we still call them — the next cycle resyncs.
    """
    cycle_start = time.monotonic()
    all_polls: list[FundingPoll] = []

    # Sort by stagger so we walk the cycle in time order.
    ordered = sorted(POLLERS.items(), key=lambda kv: EXCHANGE_STAGGER_S.get(kv[0], 0))
    for exch, fn in ordered:
        offset = EXCHANGE_STAGGER_S.get(exch, 0)
        sleep_for = offset - (time.monotonic() - cycle_start)
        if sleep_for > 0:
            time.sleep(sleep_for)
        now = datetime.now(tz=timezone.utc)
        try:
            polls = fn(now)
        except Exception as e:
            log.error(f"  {exch}: poller crashed: {e}")
            continue
        log.info(f"  {exch}: {len(polls)} polls")
        all_polls.extend(polls)

    inserted = 0
    if dry_run:
        if all_polls:
            log.info(f"  dry-run sample: {all_polls[0]}")
    elif conn is not None:
        inserted = insert_polls(conn, all_polls)
        log.info(f"  inserted {inserted} new rows ({len(all_polls) - inserted} duplicates)")
        try:
            alerter.run_alerts(conn)
        except Exception as e:
            log.error(f"  alerter: {e}")
    return inserted


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true",
                    help="run a single cycle then exit (smoke test)")
    ap.add_argument("--dry-run", action="store_true",
                    help="poll + log but do not write to DB or send alerts")
    args = ap.parse_args()

    conn = None
    if not args.dry_run:
        conn = psycopg2.connect(get_db_url())

    try:
        if args.once:
            log.info("=== single cycle ===")
            run_cycle(conn, args.dry_run)
            return
        log.info("=== loop, 60s cadence ===")
        while True:
            tick = time.monotonic()
            try:
                run_cycle(conn, args.dry_run)
            except Exception as e:
                log.error(f"cycle failed: {e}")
            elapsed = time.monotonic() - tick
            sleep_for = max(0.0, POLL_INTERVAL_S - elapsed)
            log.info(f"cycle done in {elapsed:.1f}s, sleeping {sleep_for:.1f}s")
            time.sleep(sleep_for)
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()

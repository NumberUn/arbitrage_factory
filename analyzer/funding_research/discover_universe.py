"""
Universe discovery script for funding-rate research (T-076).

Hits the public instrument-listing endpoint of each of the 8 exchanges and
prints, per canonical symbol, which exchanges list it. The output is the basis
for `universe.py` (the curated SYMBOL_UNIVERSE dict consumed by fetch.py).

Endpoints (verified 2026-04-28):
  - Binance USDM perps:   GET https://fapi.binance.com/fapi/v1/exchangeInfo
                          → symbols[] with contractType=PERPETUAL, quoteAsset=USDT
  - BitMEX active inst.:  GET https://www.bitmex.com/api/v1/instrument/active
                          → list[]; perps have typ='FFWCSX', state='Open'
  - dYdX v4 markets:      GET https://indexer.dydx.trade/v4/perpetualMarkets
                          → markets[<TICKER>] e.g. 'BTC-USD'
  - OKX SWAP listing:     GET https://www.okx.com/api/v5/public/instruments
                          ?instType=SWAP → data[].instId, settleCcy='USDT'
  - Bybit linear listing: GET https://api.bybit.com/v5/market/instruments-info
                          ?category=linear (paginated via cursor)
  - Hyperliquid universe: POST https://api.hyperliquid.xyz/info
                          body={"type":"meta"} → universe[].name (k-prefix
                          for thousand-units, e.g. 'kPEPE' = 1000 PEPE)
  - Toobit contracts:     GET https://api.toobit.com/api/v1/exchangeInfo
                          → contracts[]; symbol like 'BTC-SWAP-USDT', with
                          'underlying' field giving the base ticker
  - BingX swap list:      GET https://open-api.bingx.com/openApi/swap/v2/quote/contracts
                          → data[].symbol like 'BTC-USDT'

Canonicalization: each lister returns dict[canonical -> exchange_specific_symbol].
Canonical = uppercase base ticker (BTC, ETH, DOGE, PEPE, ...). When an exchange
uses a thousand-units variant (kPEPE, 1000PEPE, 1MBABYDOGE) we still canonicalize
to the base ticker — the mapping table records the per-exchange string verbatim.

Run:
    python3 discover_universe.py            # prints intersection table
    python3 discover_universe.py --json out # also dump raw per-exchange dump

§8 (CLAUDE.md): every endpoint URL + key response field is documented inline.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections import defaultdict
from typing import Callable

import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("discover")

REQUEST_SLEEP_S = 0.25
HTTP_TIMEOUT_S = 30
MAX_BACKOFF_S = 60


def http_request(method: str, url: str, **kwargs) -> requests.Response:
    """Mirror fetch.py's backoff (4 retries, 429/5xx aware)."""
    backoff = 1.0
    for _ in range(6):
        try:
            r = requests.request(method, url, timeout=HTTP_TIMEOUT_S, **kwargs)
        except requests.RequestException as e:
            log.warning(f"HTTP error {url}: {e} (retry in {backoff:.0f}s)")
            time.sleep(min(backoff, MAX_BACKOFF_S))
            backoff *= 2
            continue
        if r.status_code == 429 or r.status_code >= 500:
            log.warning(f"HTTP {r.status_code} on {url} (retry in {backoff:.0f}s)")
            time.sleep(min(backoff, MAX_BACKOFF_S))
            backoff *= 2
            continue
        return r
    raise RuntimeError(f"giving up on {url}")


# ---------------------------------------------------------------------------
# Per-exchange listers — each returns dict[canonical -> exchange_specific]
# ---------------------------------------------------------------------------

# Common thousand-unit / million-unit prefixes used by Binance, Bybit, Toobit
# for low-priced memecoins. '1MBABYDOGE' -> 'BABYDOGE', '1000PEPE' -> 'PEPE'.
_UNIT_PREFIXES = ("10000", "1000", "100", "1M")


def _strip_unit_prefix(s: str) -> str:
    for p in _UNIT_PREFIXES:
        if s.startswith(p) and len(s) > len(p) and s[len(p)].isalpha():
            return s[len(p):]
    return s


def list_binance() -> dict[str, str]:
    """USDM perpetuals: contractType=PERPETUAL, quoteAsset=USDT, status=TRADING.

    Binance also uses thousand-unit prefixes for memecoins (1000PEPE, 1000SHIB,
    1000BONK, 1000FLOKI). We canonicalize via _strip_unit_prefix so PEPE on
    Binance maps to symbol '1000PEPEUSDT' under canonical 'PEPE'.
    """
    r = http_request("GET", "https://fapi.binance.com/fapi/v1/exchangeInfo")
    out = {}
    for s in r.json().get("symbols", []):
        if (s.get("contractType") == "PERPETUAL"
                and s.get("quoteAsset") == "USDT"
                and s.get("status") == "TRADING"):
            base_raw = s.get("baseAsset", "").upper()
            base = _strip_unit_prefix(base_raw)
            sym = s.get("symbol")
            if base and sym and base not in out:
                out[base] = sym
    return out


# BitMEX: special-case XBT→BTC. Prefer USDT-linear (FFWCSX with settlCurrency=USDt
# and symbol ending in USDT) — matches what other venues use. T-073 hardcoded
# XBTUSD/ETHUSD (inverse) for BTC/ETH but SOLUSDT (linear) for SOL; we preserve
# T-073's exact strings via universe.py overrides, and use USDT-linear here for
# the *new* tokens.
_BITMEX_ROOT_REMAP = {"XBT": "BTC"}


def list_bitmex() -> dict[str, str]:
    r = http_request("GET", "https://www.bitmex.com/api/v1/instrument/active")
    out = {}
    for it in r.json():
        if it.get("typ") != "FFWCSX" or it.get("state") != "Open":
            continue
        sym = it.get("symbol", "")
        # Prefer USDt-settled linear perps (symbol ends in USDT).
        if not sym.endswith("USDT"):
            continue
        root = (it.get("rootSymbol") or "").upper()
        canonical = _BITMEX_ROOT_REMAP.get(root, root)
        if canonical:
            out[canonical] = sym
    # Inverse perps (USD-settled) — keep as fallback so that BTC/ETH which
    # historically used XBTUSD/ETHUSD remain discoverable. Only add if not
    # already present from the linear side.
    for it in r.json():
        if it.get("typ") != "FFWCSX" or it.get("state") != "Open":
            continue
        sym = it.get("symbol", "")
        if not sym.endswith("USD"):
            continue
        root = (it.get("rootSymbol") or "").upper()
        canonical = _BITMEX_ROOT_REMAP.get(root, root)
        if canonical and canonical not in out:
            out[canonical] = sym
    return out


def list_dydx() -> dict[str, str]:
    """v4 indexer: markets is a dict keyed by ticker like 'BTC-USD'."""
    r = http_request("GET", "https://indexer.dydx.trade/v4/perpetualMarkets")
    out = {}
    for ticker, m in r.json().get("markets", {}).items():
        if m.get("status") != "ACTIVE":
            continue
        if not ticker.endswith("-USD"):
            continue
        base = ticker[:-len("-USD")].upper()
        out[base] = ticker
    return out


def list_okx() -> dict[str, str]:
    """SWAP instruments, settled in USDT (skip USD-settled inverse and USDC)."""
    r = http_request("GET", "https://www.okx.com/api/v5/public/instruments",
                     params={"instType": "SWAP"})
    out = {}
    for it in r.json().get("data", []):
        if it.get("state") != "live":
            continue
        if it.get("settleCcy") != "USDT":
            continue
        inst = it.get("instId", "")
        if not inst.endswith("-USDT-SWAP"):
            continue
        base = inst[:-len("-USDT-SWAP")].upper()
        out[base] = inst
    return out


def list_bybit() -> dict[str, str]:
    """v5 linear perps. Pagination via nextPageCursor (max 1000/page)."""
    out = {}
    cursor = ""
    for _ in range(20):
        r = http_request("GET", "https://api.bybit.com/v5/market/instruments-info",
                         params={"category": "linear", "limit": 1000, "cursor": cursor})
        body = r.json()
        for it in body.get("result", {}).get("list", []):
            if it.get("contractType") != "LinearPerpetual":
                continue
            if it.get("status") != "Trading":
                continue
            if it.get("quoteCoin") != "USDT":
                continue
            base_raw = (it.get("baseCoin") or "").upper()
            base = _strip_unit_prefix(base_raw)
            sym = it.get("symbol")
            if base and sym and base not in out:
                out[base] = sym
        cursor = body.get("result", {}).get("nextPageCursor", "")
        if not cursor:
            break
        time.sleep(REQUEST_SLEEP_S)
    return out


# Hyperliquid k-prefix (thousand-units): 'kPEPE' → canonical PEPE.
_HL_K_PREFIX = "k"


def list_hyperliquid() -> dict[str, str]:
    r = http_request("POST", "https://api.hyperliquid.xyz/info", json={"type": "meta"})
    out = {}
    for u in r.json().get("universe", []):
        if u.get("isDelisted"):
            continue
        name = u.get("name", "")
        if not name:
            continue
        if name.startswith(_HL_K_PREFIX) and len(name) > 1 and name[1].isupper():
            canonical = name[1:].upper()
        else:
            canonical = name.upper()
        out[canonical] = name
    return out


# Toobit: 'BTC-SWAP-USDT', with 'underlying' field. Some have '1000', '1M' prefixes.
def list_toobit() -> dict[str, str]:
    r = http_request("GET", "https://api.toobit.com/api/v1/exchangeInfo")
    out = {}
    for c in r.json().get("contracts", []):
        if c.get("status") != "TRADING":
            continue
        if c.get("quoteAsset") != "USDT":
            continue
        sym = c.get("symbol", "")
        if not sym.endswith("-SWAP-USDT"):
            continue
        underlying = (c.get("underlying") or "").upper()
        canonical = _strip_unit_prefix(underlying)
        if canonical and canonical not in out:
            out[canonical] = sym
    return out


def list_bingx() -> dict[str, str]:
    """BingX swap contracts. Symbols look like 'BTC-USDT'."""
    r = http_request("GET", "https://open-api.bingx.com/openApi/swap/v2/quote/contracts")
    body = r.json()
    out = {}
    if body.get("code") != 0:
        log.warning(f"bingx contracts code={body.get('code')} msg={body.get('msg')}")
        return out
    for c in body.get("data", []):
        sym = c.get("symbol", "")
        if not sym.endswith("-USDT"):
            continue
        base = sym[:-len("-USDT")].upper()
        out[base] = sym
    return out


LISTERS: dict[str, Callable[[], dict[str, str]]] = {
    "binance":     list_binance,
    "bitmex":      list_bitmex,
    "dydx":        list_dydx,
    "okx":         list_okx,
    "bybit":       list_bybit,
    "hyperliquid": list_hyperliquid,
    "toobit":      list_toobit,
    "bingx":       list_bingx,
}

# Six "main" exchanges used for the listing-coverage criterion. Toobit and BingX
# are deliberately excluded from the gating intersection (per task spec): their
# listings are noisy and we don't want to drop a candidate just because they
# don't list it.
MAIN_EXCHANGES = ("binance", "bitmex", "dydx", "okx", "bybit", "hyperliquid")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=None,
                    help="optional path to dump the full per-exchange map as JSON")
    ap.add_argument("--min-main", type=int, default=3,
                    help="minimum number of MAIN exchanges that must list a symbol "
                         "(default 3; preserves T-073 BTC/ETH/SOL semantics)")
    args = ap.parse_args()

    per_exch: dict[str, dict[str, str]] = {}
    for exch, fn in LISTERS.items():
        log.info(f"-- {exch} --")
        try:
            per_exch[exch] = fn()
            log.info(f"   {len(per_exch[exch])} symbols")
        except Exception as e:
            log.error(f"   FAILED: {e}")
            per_exch[exch] = {}
        time.sleep(REQUEST_SLEEP_S)

    # Build canonical → {exchange: exchange_specific_symbol}
    universe: dict[str, dict[str, str]] = defaultdict(dict)
    for exch, mapping in per_exch.items():
        for canonical, sym in mapping.items():
            universe[canonical][exch] = sym

    # Coverage on the 6 main exchanges
    rows = []
    for canonical, ex_map in universe.items():
        main_hits = sum(1 for e in MAIN_EXCHANGES if e in ex_map)
        all_hits = len(ex_map)
        rows.append((canonical, main_hits, all_hits, ex_map))
    rows.sort(key=lambda r: (-r[1], -r[2], r[0]))

    log.info("")
    log.info(f"=== Symbols listed on >= {args.min_main} of the {len(MAIN_EXCHANGES)} main exchanges ===")
    log.info(f"{'symbol':<14} {'main/6':>6} {'all/8':>5}  exchanges")
    for canonical, main_hits, all_hits, ex_map in rows:
        if main_hits >= args.min_main:
            ex_str = ",".join(sorted(ex_map.keys()))
            log.info(f"{canonical:<14} {main_hits:>6} {all_hits:>5}  {ex_str}")

    if args.json:
        with open(args.json, "w") as f:
            json.dump({
                "main_exchanges": list(MAIN_EXCHANGES),
                "per_exchange_total": {e: len(m) for e, m in per_exch.items()},
                "universe": {k: v for k, v in universe.items()},
            }, f, indent=2, sort_keys=True)
        log.info(f"Wrote raw map → {args.json}")


if __name__ == "__main__":
    main()

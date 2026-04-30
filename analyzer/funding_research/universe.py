"""
SYMBOL_UNIVERSE — canonical-symbol → per-exchange-symbol mapping for the funding
research pipeline (T-076 extension of T-073).

Each top-level key is a CANONICAL symbol (BTC, ETH, DOGE, ...). The inner dict
maps an exchange name to that exchange's actual perp ticker. fetch.py iterates
over this dict; analyze.py groups across exchanges by the canonical key.

How this file was built:
  1. discover_universe.py hits the public instrument-listing endpoint of each
     of the 8 exchanges and prints, per canonical symbol, which venues list it.
  2. The list below was hand-curated from that output: 3 large-caps from T-073
     plus 24 small/mid-caps that satisfy "listed on >= 5 of the 6 main exchanges
     {binance, bitmex, dydx, okx, bybit, hyperliquid}".
  3. T-073's BTC/ETH/SOL strings are preserved exactly: BitMEX uses
     XBTUSD/ETHUSD (USD-settled inverse) for BTC/ETH but SOLUSDT (USDT-linear)
     for SOL — same as T-073.

Per-exchange symbol-naming surprises (encoded below):
  - BitMEX uses XBT, not BTC, and BTC/ETH legacy contracts are USD-settled
    inverse perps. New tokens (post-2024) are USDT-linear (e.g., DOGEUSDT).
  - Binance, Bybit, Toobit use thousand-unit prefixes for low-priced memecoins:
    1000PEPEUSDT, 1000SHIBUSDT, 1000BONKUSDT, 1000FLOKIUSDT, etc.
  - Hyperliquid uses 'k' prefix for the same idea: kPEPE = 1000 PEPE units.
  - OKX and dYdX list these memecoins WITHOUT a prefix (PEPE-USDT-SWAP,
    PEPE-USD).
  - Funding rates are unit-invariant (they're a percentage of notional), so
    comparing 1000PEPEUSDT funding on Binance vs PEPE-USDT-SWAP on OKX is valid.
  - MATIC was renamed to POL on every venue we hit; we use POL.

Symbols on fewer than 6 main venues (gaps noted):
  - ATOM, APT, TIA, FLOKI: missing on BitMEX.
  - PEPE: missing on BingX (still on 6 of 6 main venues).
  - SHIB: missing on Bybit.
  - BONK: missing on BitMEX and BingX (5 main venues).
analyze.py handles missing-on-some-venues gracefully (T-073 already had to,
since not every exchange listed BTC/ETH/SOL the same way).
"""

from __future__ import annotations

# Canonical symbol → {exchange: exchange_specific_symbol}.
# Order: T-073 large-caps first, then alphabetized small/mid-caps.
SYMBOL_UNIVERSE: dict[str, dict[str, str]] = {
    # ---- T-073 large-caps (preserved verbatim from fetch.py:EXCHANGE_SYMBOLS) ----
    "BTC": {
        "binance":     "BTCUSDT",
        "bitmex":      "XBTUSD",          # legacy USD-settled inverse perp
        "dydx":        "BTC-USD",
        "okx":         "BTC-USDT-SWAP",
        "bybit":       "BTCUSDT",
        "hyperliquid": "BTC",
        "toobit":      "BTC-SWAP-USDT",
        "bingx":       "BTC-USDT",
    },
    # T-086: BitMEX-only canonical entry to fetch the LINEAR (USDT-margined)
    # variant of BTC for inverse-vs-linear funding equivalence comparison.
    # Only contains the BitMEX entry on purpose — analyze.py can still group
    # by canonical symbol; cross-exchange comparison stays anchored on "BTC".
    "BTC_USDT": {
        "bitmex":      "XBTUSDT",
    },
    "ETH": {
        "binance":     "ETHUSDT",
        "bitmex":      "ETHUSD",          # legacy USD-settled inverse perp
        "dydx":        "ETH-USD",
        "okx":         "ETH-USDT-SWAP",
        "bybit":       "ETHUSDT",
        "hyperliquid": "ETH",
        "toobit":      "ETH-SWAP-USDT",
        "bingx":       "ETH-USDT",
    },
    # T-086: BitMEX-only canonical entry to fetch the LINEAR (USDT-margined)
    # variant of ETH for inverse-vs-linear funding equivalence comparison.
    # Only contains the BitMEX entry on purpose — analyze.py can still group
    # by canonical symbol; cross-exchange comparison stays anchored on "ETH".
    "ETH_USDT": {
        "bitmex":      "ETHUSDT",
    },
    "SOL": {
        "binance":     "SOLUSDT",
        "bitmex":      "SOLUSDT",         # USDT-linear (BitMEX added later)
        "dydx":        "SOL-USD",
        "okx":         "SOL-USDT-SWAP",
        "bybit":       "SOLUSDT",
        "hyperliquid": "SOL",
        "toobit":      "SOL-SWAP-USDT",
        "bingx":       "SOL-USDT",
    },

    # ---- Large alts ----
    "XRP":  {"binance":"XRPUSDT",  "bitmex":"XRPUSDT",  "dydx":"XRP-USD",  "okx":"XRP-USDT-SWAP",  "bybit":"XRPUSDT",  "hyperliquid":"XRP",  "toobit":"XRP-SWAP-USDT",  "bingx":"XRP-USDT"},
    "ADA":  {"binance":"ADAUSDT",  "bitmex":"ADAUSDT",  "dydx":"ADA-USD",  "okx":"ADA-USDT-SWAP",  "bybit":"ADAUSDT",  "hyperliquid":"ADA",  "toobit":"ADA-SWAP-USDT",  "bingx":"ADA-USDT"},
    "AVAX": {"binance":"AVAXUSDT", "bitmex":"AVAXUSDT", "dydx":"AVAX-USD", "okx":"AVAX-USDT-SWAP", "bybit":"AVAXUSDT", "hyperliquid":"AVAX", "toobit":"AVAX-SWAP-USDT", "bingx":"AVAX-USDT"},
    "LINK": {"binance":"LINKUSDT", "bitmex":"LINKUSDT", "dydx":"LINK-USD", "okx":"LINK-USDT-SWAP", "bybit":"LINKUSDT", "hyperliquid":"LINK", "toobit":"LINK-SWAP-USDT", "bingx":"LINK-USDT"},
    "DOT":  {"binance":"DOTUSDT",  "bitmex":"DOTUSDT",  "dydx":"DOT-USD",  "okx":"DOT-USDT-SWAP",  "bybit":"DOTUSDT",  "hyperliquid":"DOT",  "toobit":"DOT-SWAP-USDT",  "bingx":"DOT-USDT"},
    "LTC":  {"binance":"LTCUSDT",  "bitmex":"LTCUSDT",  "dydx":"LTC-USD",  "okx":"LTC-USDT-SWAP",  "bybit":"LTCUSDT",  "hyperliquid":"LTC",  "toobit":"LTC-SWAP-USDT",  "bingx":"LTC-USDT"},
    "BCH":  {"binance":"BCHUSDT",  "bitmex":"BCHUSDT",  "dydx":"BCH-USD",  "okx":"BCH-USDT-SWAP",  "bybit":"BCHUSDT",  "hyperliquid":"BCH",  "toobit":"BCH-SWAP-USDT",  "bingx":"BCH-USDT"},

    # ---- L2 / infra ----
    "ARB":  {"binance":"ARBUSDT",  "bitmex":"ARBUSDT",  "dydx":"ARB-USD",  "okx":"ARB-USDT-SWAP",  "bybit":"ARBUSDT",  "hyperliquid":"ARB",  "toobit":"ARB-SWAP-USDT",  "bingx":"ARB-USDT"},
    "OP":   {"binance":"OPUSDT",   "bitmex":"OPUSDT",   "dydx":"OP-USD",   "okx":"OP-USDT-SWAP",   "bybit":"OPUSDT",   "hyperliquid":"OP",   "toobit":"OP-SWAP-USDT",   "bingx":"OP-USDT"},
    "POL":  {"binance":"POLUSDT",  "bitmex":"POLUSDT",  "dydx":"POL-USD",  "okx":"POL-USDT-SWAP",  "bybit":"POLUSDT",  "hyperliquid":"POL",  "toobit":"POL-SWAP-USDT",  "bingx":"POL-USDT"},
    "NEAR": {"binance":"NEARUSDT", "bitmex":"NEARUSDT", "dydx":"NEAR-USD", "okx":"NEAR-USDT-SWAP", "bybit":"NEARUSDT", "hyperliquid":"NEAR", "toobit":"NEAR-SWAP-USDT", "bingx":"NEAR-USDT"},
    "ATOM": {"binance":"ATOMUSDT",                       "dydx":"ATOM-USD","okx":"ATOM-USDT-SWAP", "bybit":"ATOMUSDT", "hyperliquid":"ATOM", "toobit":"ATOM-SWAP-USDT", "bingx":"ATOM-USDT"},
    "APT":  {"binance":"APTUSDT",                        "dydx":"APT-USD", "okx":"APT-USDT-SWAP",  "bybit":"APTUSDT",  "hyperliquid":"APT",  "toobit":"APT-SWAP-USDT",  "bingx":"APT-USDT"},
    "FIL":  {"binance":"FILUSDT",  "bitmex":"FILUSDT",  "dydx":"FIL-USD",  "okx":"FIL-USDT-SWAP",  "bybit":"FILUSDT",  "hyperliquid":"FIL",  "toobit":"FIL-SWAP-USDT",  "bingx":"FIL-USDT"},

    # ---- Memecoins (note thousand-unit naming on Binance/Bybit/Toobit + k-prefix on Hyperliquid) ----
    "DOGE":  {"binance":"DOGEUSDT",      "bitmex":"DOGEUSDT", "dydx":"DOGE-USD",  "okx":"DOGE-USDT-SWAP",  "bybit":"DOGEUSDT",      "hyperliquid":"DOGE",  "toobit":"DOGE-SWAP-USDT",      "bingx":"DOGE-USDT"},
    "PEPE":  {"binance":"1000PEPEUSDT",  "bitmex":"PEPEUSDT", "dydx":"PEPE-USD",  "okx":"PEPE-USDT-SWAP",  "bybit":"1000PEPEUSDT",  "hyperliquid":"kPEPE", "toobit":"1000PEPE-SWAP-USDT"},
    "WIF":   {"binance":"WIFUSDT",       "bitmex":"WIFUSDT",  "dydx":"WIF-USD",   "okx":"WIF-USDT-SWAP",   "bybit":"WIFUSDT",       "hyperliquid":"WIF",   "toobit":"WIF-SWAP-USDT",       "bingx":"WIF-USDT"},
    "SHIB":  {"binance":"1000SHIBUSDT",  "bitmex":"SHIBUSDT", "dydx":"SHIB-USD",  "okx":"SHIB-USDT-SWAP",                          "hyperliquid":"kSHIB", "toobit":"1000SHIB-SWAP-USDT",  "bingx":"SHIB-USDT"},
    "BONK":  {"binance":"1000BONKUSDT",                       "dydx":"BONK-USD",  "okx":"BONK-USDT-SWAP",  "bybit":"1000BONKUSDT",  "hyperliquid":"kBONK", "toobit":"1000BONK-SWAP-USDT"},
    "FLOKI": {"binance":"1000FLOKIUSDT",                      "dydx":"FLOKI-USD", "okx":"FLOKI-USDT-SWAP", "bybit":"1000FLOKIUSDT", "hyperliquid":"kFLOKI","toobit":"1000FLOKI-SWAP-USDT", "bingx":"FLOKI-USDT"},

    # ---- Newer trend tokens ----
    "TIA":  {"binance":"TIAUSDT",                        "dydx":"TIA-USD", "okx":"TIA-USDT-SWAP",  "bybit":"TIAUSDT",  "hyperliquid":"TIA",  "toobit":"TIA-SWAP-USDT",  "bingx":"TIA-USDT"},
    "SUI":  {"binance":"SUIUSDT",  "bitmex":"SUIUSDT",  "dydx":"SUI-USD", "okx":"SUI-USDT-SWAP",  "bybit":"SUIUSDT",  "hyperliquid":"SUI",  "toobit":"SUI-SWAP-USDT",  "bingx":"SUI-USDT"},
    "JUP":  {"binance":"JUPUSDT",  "bitmex":"JUPUSDT",  "dydx":"JUP-USD", "okx":"JUP-USDT-SWAP",  "bybit":"JUPUSDT",  "hyperliquid":"JUP",  "toobit":"JUP-SWAP-USDT",  "bingx":"JUP-USDT"},
    "SEI":  {"binance":"SEIUSDT",  "bitmex":"SEIUSDT",  "dydx":"SEI-USD", "okx":"SEI-USDT-SWAP",  "bybit":"SEIUSDT",  "hyperliquid":"SEI",  "toobit":"SEI-SWAP-USDT",  "bingx":"SEI-USDT"},
}


# T-086: BitMEX-only single-exchange entries used solely for inverse-vs-linear
# comparison; they're not meant to participate in pairwise cross-exchange stats.
T086_SINGLE_EXCHANGE_SYMBOLS = ("BTC_USDT", "ETH_USDT")

# Sanity check at import time: every entry must have >= 2 exchanges (otherwise
# there's nothing to compare against in pairwise_stats). T-086 single-exchange
# entries are exempt.
for _canonical, _ex_map in SYMBOL_UNIVERSE.items():
    if _canonical in T086_SINGLE_EXCHANGE_SYMBOLS:
        continue
    if len(_ex_map) < 2:
        raise AssertionError(
            f"{_canonical}: only {len(_ex_map)} exchange entries; need >= 2"
        )

# Symbols added by T-076 (everything that isn't BTC/ETH/SOL). analyze.py uses
# this to label the "Small/Mid-Cap Top Combos" section.
T073_SYMBOLS = ("BTC", "ETH", "SOL")
T076_NEW_SYMBOLS = tuple(
    s for s in SYMBOL_UNIVERSE
    if s not in T073_SYMBOLS and s not in T086_SINGLE_EXCHANGE_SYMBOLS
)

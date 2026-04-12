# Task: Implement Dynamic Pair Selection for Go Parser

You are working on a crypto spatial arbitrage system. Your Mac has SSH access
to production servers but this task is CODE ONLY — no deployment.

## Context

Read these files FIRST before writing any code:
- `.claude/skills/arbitrage/SKILL.md` — section "Dynamic Pair Selection"
- `parsers/go-parser/types.go` — current type definitions
- `parsers/go-parser/main.go` — current startup flow
- `configs/exchanges.yaml` — updated config with `pair_selection` fields
- `parsers/go-parser/exchange_binance.go` — reference parser
- `parsers/go-parser/exchange_mexc.go` — reference parser

## What to implement

### 1. Update `types.go`

Add `PairSelectionConfig` struct and update `MarketConfig`:

```go
type PairSelectionConfig struct {
    Mode         string  `yaml:"mode"`           // "static" | "dynamic"
    MaxPairs     int     `yaml:"max_pairs"`
    ExcludeTopN  int     `yaml:"exclude_top_n"`
    QuoteFilter  string  `yaml:"quote_filter"`
    MinVolumeUSD float64 `yaml:"min_volume_usd"`
}

type MarketConfig struct {
    Pairs         []string             `yaml:"pairs"`
    WSEndpoint    string               `yaml:"ws_endpoint"`
    PairSelection *PairSelectionConfig `yaml:"pair_selection"`
}
```

### 2. Create `parsers/go-parser/pair_selector.go`

New file. Implements:

```go
type PairSelector struct {
    restURL     string
    parserSlug  string   // "binance" | "mexc" etc
    config      PairSelectionConfig
    logger      *zap.Logger
}

func NewPairSelector(restURL, parserSlug string, config PairSelectionConfig, logger *zap.Logger) *PairSelector

// SelectPairs fetches tickers from REST API, applies filters, returns canonical pairs
func (ps *PairSelector) SelectPairs() ([]string, error)
```

**Logic:**
1. HTTP GET to exchange REST API (10 second timeout)
2. Parse response based on `parserSlug`:
   - **Binance spot**: GET `{restURL}/api/v3/ticker/24hr`
     - Response: array of `{"symbol":"BTCUSDT","quoteVolume":"123456.78",...}`
     - Filter: symbol ends with `ps.config.QuoteFilter` (e.g. "USDT")
   - **Binance futures**: GET `https://fapi.binance.com/fapi/v1/ticker/24hr`
     - Same format as spot
   - **MEXC**: GET `{restURL}/api/v3/ticker/24hr`
     - Same format as Binance
3. Convert symbols to canonical pairs: `DOGEUSDT` → `DOGE/USDT`
   - Split by removing quote asset suffix
   - Skip symbols that don't end with QuoteFilter
4. Sort by quoteVolume descending
5. Remove first `ExcludeTopN` entries
6. Remove entries with quoteVolume < `MinVolumeUSD`
7. If remaining < `MaxPairs`, use all remaining
8. Else: `math/rand` shuffle remaining, take first `MaxPairs`
9. Return canonical pairs slice
10. On ANY error: return `nil, err` (caller falls back to static pairs)

**Important:**
- Use `crypto/rand` to seed `math/rand` for proper randomness
- Log at INFO: how many pairs selected, pool size, how many excluded
- Log at DEBUG: the actual list of selected pairs

### 3. Add `BuildSymbolMap` to `ExchangeParser` interface

In `main.go`, add to the interface:
```go
BuildSymbolMap(pairs []string) map[string]string
```

Implement in each parser:
- **BinanceParser**: `BTC/USDT` → key `btcusdt`, value `BTC/USDT`
  (lowercase, no slash — that's how Binance streams name them)
- **BinanceFuturesParser**: same as Binance
- **MEXCParser**: `BTC/USDT` → key `BTCUSDT`, value `BTC/USDT`
  (uppercase, no slash)

### 4. Modify `main.go` startup flow

In `connectAndParse()`, BEFORE launching market goroutines:

```go
for marketType, marketCfg := range exchCfg.Markets {
    // NEW: Dynamic pair selection
    if marketCfg.PairSelection != nil && marketCfg.PairSelection.Mode == "dynamic" {
        restURL := exchCfg.RestURL
        // For futures, use futures REST URL
        if marketType == "perp" || marketType == "futures" {
            if exchCfg.Parser == "binance" {
                restURL = "https://fapi.binance.com"
            }
        }

        selector := NewPairSelector(restURL, exchCfg.Parser, *marketCfg.PairSelection, log)
        selected, err := selector.SelectPairs()
        if err != nil {
            log.Warn("dynamic pair selection failed, using static fallback",
                zap.String("market", marketType),
                zap.Error(err),
            )
            // keep marketCfg.Pairs as-is (static fallback)
        } else {
            marketCfg.Pairs = selected
            // Rebuild symbol_map for dynamically selected pairs
            exchCfg.SymbolMap = parser.BuildSymbolMap(selected)
        }
    }
    // ... existing goroutine launch code
}
```

### 5. Update `symbol_map` usage

Currently `parseDepthMessage()` uses the static `symbol_map` from config.
With dynamic selection, the symbol_map is rebuilt at startup.
Make sure the rebuilt map is passed through to message parsing.

The `pairs` slice passed to `parseWebSocket()` already comes from `marketCfg.Pairs`,
which we modify above — so the WS subscription will use the dynamically selected pairs.

## Constraints

- Do NOT modify any files outside `parsers/go-parser/` and `configs/`
- Do NOT add any external dependencies — use only stdlib + existing deps
- All HTTP calls must have 10s timeout
- On REST failure, ALWAYS fall back to static pairs with WARN log
- Run `go vet ./...` and `go build ./...` after changes to verify compilation
- The code must compile cleanly — if `go build` fails, fix it before committing

## Verification

After implementing:
1. `cd parsers/go-parser && go vet ./...` — must pass
2. `go build -o /dev/null ./...` — must compile
3. Check that `exchanges.yaml` parses correctly with new PairSelection fields
4. If compilation fails, read the error, fix it, and retry. Loop until clean.

## Commit

When done and compiling clean:
```
git add -A
git commit -m "feat: dynamic pair selection — exclude top-N, random tail sampling

Adds PairSelector that fetches all pairs from exchange REST API at startup,
excludes top N by 24h volume, and randomly picks max_pairs from the tail.
Falls back to static pairs list on REST failure.

New config fields: pair_selection.mode, max_pairs, exclude_top_n, quote_filter, min_volume_usd"
```

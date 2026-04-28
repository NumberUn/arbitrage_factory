package main

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Pre-flight order validation (T-067)
//
// Why this file exists:
//   On 2026-04-27 Toobit rejected an ETH/USD order because the size was below
//   the exchange's minimum contract value. The trader had already placed leg A
//   on BitMEX, so this caused a naked position. Every exchange exposes its
//   instrument constraints (min_notional, min_qty, lot_step, tick_size) via a
//   public REST endpoint. We check those BEFORE placing any order — if either
//   leg would violate constraints, the whole signal is skipped.
//
// Per-exchange instrument endpoints (verified live 2026-04-28):
//
//   Toobit  GET /api/v1/exchangeInfo
//           https://toobit-docs.github.io/apidocs/usdt-perpetual/
//           Response: { "contracts":[{"symbol":"BTC-SWAP-USDT",
//             "contractMultiplier":"0.001",
//             "filters":[
//               {"filterType":"PRICE_FILTER","tickSize":"0.1"},
//               {"filterType":"LOT_SIZE","minQty":"0.0001","maxQty":"120",
//                "stepSize":"0.0001"},
//               {"filterType":"MIN_NOTIONAL","minNotional":"0"}, ... ]}] }
//           NOTE: Toobit LOT_SIZE values are in CONTRACT count; we convert to
//           base units by multiplying by contractMultiplier so the validator
//           speaks the same units as the strategy.
//
//   BingX   GET /openApi/swap/v2/quote/contracts
//           https://bingx-api.github.io/docs/#/en-us/swapV2/market-api.html
//           Response: { "code":0, "data":[{"symbol":"BTC-USDT",
//             "size":"0.0001","quantityPrecision":4,"pricePrecision":1,
//             "tradeMinQuantity":0.0001,"tradeMinUSDT":2,...}] }
//           NOTE: BingX does NOT expose tick/step directly — we derive
//           lot_step = 10^-quantityPrecision and tick_size = 10^-pricePrecision.
//
//   BitMEX  GET /api/v1/instrument?symbol=XBTUSD
//           https://www.bitmex.com/api/explorer/#!/Instrument/Instrument_get
//           Response: [{"symbol":"XBTUSD","lotSize":100,"tickSize":0.1,
//             "maxOrderQty":10000000,"multiplier":-100000000,"isInverse":true,
//             ... }]
//           NOTE: BitMEX inverse contracts are USD-denominated (1 contract = $1
//           on XBTUSD/ETHUSD/SOLUSD). lotSize and maxOrderQty are in CONTRACTS.
//           The strategy works in base units (BTC/ETH/SOL); we convert to base
//           by dividing contract values by the reference price at validation
//           time. We surface min_qty in base = lotSize/price, lot_step =
//           lotSize/price (1 contract = $1 → 1/price base), and there is no
//           explicit min_notional (effectively $1, the smallest contract).
//
//   dYdX v4 GET /v4/perpetualMarkets?ticker=BTC-USD
//           https://docs.dydx.exchange/api_integration-indexer/indexer_api
//           Response: { "markets": { "BTC-USD": { "ticker":"BTC-USD",
//             "tickSize":"1", "stepSize":"0.0001", ... } } }
//           NOTE: dYdX has no explicit minQty / minNotional in indexer; we use
//           stepSize as the minimum and 0 as min_notional (no constraint).
//
// Cache strategy:
//   sync.Map keyed by exchange|symbol. Each entry is {Meta, ExpiresAt}.
//   TTL = 1h. Cache miss → fetch & store. On API error during refresh of a
//   stale entry → serve stale value with a warning. On API error with NO
//   cached entry → conservative reject (return error). This is the simplest
//   thing that satisfies the T-067 spec; no Redis, no eviction goroutine.
// =============================================================================

const metaCacheTTL = 1 * time.Hour

// InstrumentMeta describes the trading constraints for one symbol on one exchange.
// All quantities are in BASE units (e.g. BTC, ETH, SOL) — the same unit space
// the strategy operates in. Notional is in USD.
type InstrumentMeta struct {
	Symbol         string
	MinNotionalUSD float64
	MinQty         float64
	LotStep        float64
	TickSize       float64
	MaxQty         float64 // 0 = no max
	Updated        time.Time
}

// metaCacheEntry wraps the cached meta with its expiry stamp.
type metaCacheEntry struct {
	meta      InstrumentMeta
	expiresAt time.Time
}

// metaCache is a process-wide cache of instrument metadata.
// Key format: exchangeName + "|" + symbol.
type metaCache struct {
	m   sync.Map
	log *zap.Logger
}

// newMetaCache returns an initialised metaCache.
func newMetaCache(log *zap.Logger) *metaCache {
	return &metaCache{log: log}
}

// metaCacheKey builds the composite key.
func metaCacheKey(exchange, symbol string) string {
	return exchange + "|" + symbol
}

// get returns a fresh meta. On cache miss it calls fetch(); if fetch fails and
// no stale entry exists, the error is propagated. If fetch fails but a stale
// entry exists, it is served and a warning is logged.
func (c *metaCache) get(ctx context.Context, exchange, symbol string,
	fetch func(context.Context, string) (InstrumentMeta, error)) (InstrumentMeta, error) {

	key := metaCacheKey(exchange, symbol)
	now := time.Now()

	if v, ok := c.m.Load(key); ok {
		entry := v.(metaCacheEntry)
		if now.Before(entry.expiresAt) {
			return entry.meta, nil
		}
		// Stale → try refresh; on error fall back to stale value.
		fresh, err := fetch(ctx, symbol)
		if err != nil {
			c.log.Warn("preflight: instrument meta refresh failed, serving stale",
				zap.String("exchange", exchange),
				zap.String("symbol", symbol),
				zap.Error(err),
			)
			return entry.meta, nil
		}
		fresh.Updated = now
		c.m.Store(key, metaCacheEntry{meta: fresh, expiresAt: now.Add(metaCacheTTL)})
		return fresh, nil
	}

	// Cold cache: must fetch.
	fresh, err := fetch(ctx, symbol)
	if err != nil {
		return InstrumentMeta{}, fmt.Errorf("preflight: cold-cache fetch failed for %s/%s: %w", exchange, symbol, err)
	}
	fresh.Updated = now
	c.m.Store(key, metaCacheEntry{meta: fresh, expiresAt: now.Add(metaCacheTTL)})
	return fresh, nil
}

// ValidateOrder verifies an OrderRequest against the instrument metadata.
// Returns nil on success, or an error whose Error() begins with one of the
// well-known reason codes used by the rejection metric / SQLite row.
//
// Reason codes:
//   "qty_below_min"            → order.Size < meta.MinQty
//   "notional_below_min"       → order.Size*order.Price < meta.MinNotionalUSD
//   "qty_not_lot_step_multiple"→ order.Size is not a multiple of meta.LotStep
//   "price_not_tick_multiple"  → order.Price is not a multiple of meta.TickSize
//   "qty_above_max"            → meta.MaxQty>0 && order.Size > meta.MaxQty
func ValidateOrder(order OrderRequest, meta InstrumentMeta) error {
	const epsilon = 1e-9

	if meta.MinQty > 0 && order.Size+epsilon < meta.MinQty {
		return fmt.Errorf("qty_below_min: size=%.10f min=%.10f", order.Size, meta.MinQty)
	}

	if meta.MinNotionalUSD > 0 && order.Price > 0 {
		notional := order.Size * order.Price
		if notional+epsilon < meta.MinNotionalUSD {
			return fmt.Errorf("notional_below_min: notional=%.4f min=%.4f", notional, meta.MinNotionalUSD)
		}
	}

	if meta.LotStep > 0 {
		ratio := order.Size / meta.LotStep
		if math.Abs(ratio-math.Round(ratio)) > 1e-6 {
			return fmt.Errorf("qty_not_lot_step_multiple: size=%.10f step=%.10f", order.Size, meta.LotStep)
		}
	}

	if meta.TickSize > 0 && order.Price > 0 {
		ratio := order.Price / meta.TickSize
		if math.Abs(ratio-math.Round(ratio)) > 1e-6 {
			return fmt.Errorf("price_not_tick_multiple: price=%.10f tick=%.10f", order.Price, meta.TickSize)
		}
	}

	if meta.MaxQty > 0 && order.Size > meta.MaxQty+epsilon {
		return fmt.Errorf("qty_above_max: size=%.10f max=%.10f", order.Size, meta.MaxQty)
	}

	return nil
}

// reasonCode strips the prefix from a ValidateOrder error and returns the bare
// reason key. Used for the rejection metric / SQLite row. Returns "" for nil.
func reasonCode(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	for i := 0; i < len(s); i++ {
		if s[i] == ':' || s[i] == ' ' {
			return s[:i]
		}
	}
	return s
}

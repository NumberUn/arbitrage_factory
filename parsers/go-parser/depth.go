package main

import (
	"math"
	"time"
)

// =============================================================================
// Depth Calculator
// Implements the "$50 minimum depth" logic:
// - If top-of-book bid/ask has >= $50 notional value, use it directly
// - If not, accumulate deeper levels until $50 is reached
// - Report weighted-average price across accumulated levels
// =============================================================================

// CalcEffectiveTOB computes the effective top-of-book at minimum USD depth.
//
// For bids: walks from best (highest) bid downward, accumulating USD value
// until minDepthUSD is reached. Returns volume-weighted average price.
//
// For asks: walks from best (lowest) ask upward, same logic.
//
// This gives us the "real" price at which you could execute a $50+ trade,
// not the possibly-thin best bid/ask that might be 0.001 BTC.
func CalcEffectiveTOB(
	raw *RawOrderbook,
	exchangeID int,
	minDepthUSD float64,
	maxInternalLatencyUs int64,
) *EffectiveTOB {
	startTime := time.Now()

	tob := &EffectiveTOB{
		ExchangeID: exchangeID,
		Pair:       raw.Pair,
		TsLocal:    startTime,
		TsExchange: raw.TsExchange,
	}

	// --- Calculate effective bid (sell side) ---
	tob.BidPrice, tob.BidQty, tob.BidDepthUSD, tob.BidLevels =
		calcWeightedSide(raw.Bids, minDepthUSD)

	// --- Calculate effective ask (buy side) ---
	tob.AskPrice, tob.AskQty, tob.AskDepthUSD, tob.AskLevels =
		calcWeightedSide(raw.Asks, minDepthUSD)

	// --- Latency calculations ---
	if !raw.TsExchange.IsZero() {
		// Exchange provided a timestamp → calculate real network latency
		tob.LatencyUs = tob.TsLocal.Sub(raw.TsExchange).Microseconds()
		if tob.LatencyUs < 0 {
			tob.LatencyUs = 0 // clamp clock-skew artifacts
		}
		tob.LatencyMs = int(tob.LatencyUs / 1000) // backward compat
	} else if raw.PushIntervalMs > 0 {
		// No exchange timestamp → estimate from inter-arrival timing
		tracker := LatencyRegistry.Get(exchangeID, raw.Pair, int64(raw.PushIntervalMs))
		estimatedUs := tracker.Record(tob.TsLocal)
		if estimatedUs >= 0 {
			tob.LatencyUs = estimatedUs
			tob.LatencyMs = int(estimatedUs / 1000)
			tob.LatencyEstimated = true
		}
		// -1 means not enough data yet → stays 0
	}

	elapsed := time.Since(startTime)
	tob.InternalLatencyUs = elapsed.Microseconds()

	// Flag if we're too slow — this triggers optimization alerts
	if tob.InternalLatencyUs > maxInternalLatencyUs {
		tob.LatencyAlert = true
	}

	return tob
}

// calcWeightedSide walks through orderbook levels accumulating depth.
// Returns: (weightedAvgPrice, totalQty, totalDepthUSD, levelsUsed)
//
// For bids: levels are sorted highest→lowest price
// For asks: levels are sorted lowest→highest price
//
// TWO-PASS CALCULATION:
// 1. Price/Qty: VWAP calculated up to minDepthUSD threshold (for arb spread accuracy)
// 2. DepthUSD: Total depth across ALL levels (for reporting, not limited by threshold)
//
// The weighted average price tells us: "if I wanted to trade $X worth,
// what effective price would I get?"
//
// Total depth tells us: "how much total liquidity exists on this side?"
func calcWeightedSide(
	levels []OrderLevel,
	minDepthUSD float64,
) (price float64, qty float64, depthUSD float64, levelsUsed int) {
	if len(levels) == 0 {
		return 0, 0, 0, 0
	}

	var totalNotional float64     // sum of (price * qty) — for VWAP calc up to threshold
	var totalQty float64          // qty accumulated up to threshold
	var accumulated float64       // running USD total up to threshold
	var totalDepthAllLevels float64 // sum of price*qty across ALL levels

	for i, level := range levels {
		if level.Price <= 0 || level.Qty <= 0 {
			continue
		}

		levelUSD := level.Price * level.Qty

		// ALWAYS accumulate total depth (all levels)
		totalDepthAllLevels += levelUSD

		// Check if we've reached the threshold for VWAP price calculation
		if accumulated+levelUSD >= minDepthUSD {
			// We might not need the entire level for threshold calculation
			// Take only what we need to reach minDepthUSD
			needed := minDepthUSD - accumulated
			if needed > 0 && needed < levelUSD {
				// Partial fill of this level for VWAP
				partialQty := needed / level.Price
				totalNotional += level.Price * partialQty
				totalQty += partialQty
				accumulated += needed
			} else {
				// Full level
				totalNotional += level.Price * level.Qty
				totalQty += level.Qty
				accumulated += levelUSD
			}
			levelsUsed = i + 1
			// Don't break — continue to accumulate total depth for all remaining levels
		} else {
			// Haven't reached threshold yet — keep accumulating for VWAP
			totalNotional += level.Price * level.Qty
			totalQty += level.Qty
			accumulated += levelUSD
			levelsUsed = i + 1
		}
	}

	// Edge case: not enough depth in entire book
	if totalQty == 0 {
		return 0, 0, 0, 0
	}

	// Volume-Weighted Average Price (calculated up to threshold)
	price = totalNotional / totalQty
	qty = totalQty
	depthUSD = totalDepthAllLevels // Return TOTAL depth across all levels

	// Round price to 8 decimal places to avoid float noise
	price = math.Round(price*1e8) / 1e8

	return price, qty, depthUSD, levelsUsed
}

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

// calcWeightedSide walks through orderbook levels accumulating FULL orders
// until the total depth exceeds minDepthUSD.
//
// Returns: (weightedAvgPrice, totalQty, totalDepthUSD, levelsUsed)
//
// For bids: levels are sorted highest→lowest price
// For asks: levels are sorted lowest→highest price
//
// Logic:
//   Accumulate full orders (no partial fills) until accumulated >= minDepthUSD.
//   Stop at the first order that pushes us over the threshold.
//   depthUSD = total accumulated (may be >> minDepthUSD if one order is large).
//   price = volume-weighted average price across accumulated orders.
//
// For arb: the reported depth is min(bid_depth, ask_depth) across two exchanges,
// representing the maximum tradeable volume at the observed spread.
func calcWeightedSide(
	levels []OrderLevel,
	minDepthUSD float64,
) (price float64, qty float64, depthUSD float64, levelsUsed int) {
	if len(levels) == 0 {
		return 0, 0, 0, 0
	}

	var totalNotional float64 // sum of (price * qty) — for VWAP calc
	var totalQty float64
	var accumulated float64 // running USD total

	for i, level := range levels {
		if level.Price <= 0 || level.Qty <= 0 {
			continue
		}

		levelUSD := level.Price * level.Qty

		// Accumulate full order (no partial fill)
		totalNotional += level.Price * level.Qty
		totalQty += level.Qty
		accumulated += levelUSD
		levelsUsed = i + 1

		// Stop once we've exceeded the minimum depth threshold
		if accumulated >= minDepthUSD {
			break
		}
	}

	// Edge case: not enough depth in entire book
	if totalQty == 0 {
		return 0, 0, 0, 0
	}

	// Volume-Weighted Average Price
	price = totalNotional / totalQty
	qty = totalQty
	depthUSD = accumulated // real volume of this side (full orders up to threshold)

	// Round price to 8 decimal places to avoid float noise
	price = math.Round(price*1e8) / 1e8

	return price, qty, depthUSD, levelsUsed
}

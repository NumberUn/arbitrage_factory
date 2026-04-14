package main

import (
	"math"
	"testing"
	"time"
)

// =============================================================================
// Tests for CalcEffectiveTOB — the core depth calculation
// =============================================================================

func TestCalcWeightedSide_SingleLevelSufficient(t *testing.T) {
	// Best bid is $100 * 1.0 BTC = $100 > $50 threshold → use it directly
	levels := []OrderLevel{
		{Price: 100.0, Qty: 1.0},
		{Price: 99.0, Qty: 2.0},
	}

	price, qty, depth, levelsUsed := calcWeightedSide(levels, 50.0)

	if levelsUsed != 1 {
		t.Errorf("expected 1 level, got %d", levelsUsed)
	}
	// Only need $50 worth for VWAP: 0.5 BTC at $100
	if math.Abs(qty-0.5) > 0.0001 {
		t.Errorf("expected qty ~0.5, got %f", qty)
	}
	if math.Abs(price-100.0) > 0.0001 {
		t.Errorf("expected price 100.0, got %f", price)
	}
	// Depth should be TOTAL across all levels: $100 + $198 = $298
	expectedTotalDepth := 100.0 + (99.0 * 2.0)
	if math.Abs(depth-expectedTotalDepth) > 0.01 {
		t.Errorf("expected depth $%.0f, got %f", expectedTotalDepth, depth)
	}
}

func TestCalcWeightedSide_NeedsMultipleLevels(t *testing.T) {
	// Best bid: $100 * 0.1 = $10 — not enough
	// Next bid: $99 * 0.2 = $19.8 — still not enough ($29.8)
	// Next bid: $98 * 0.5 = $49 — now we have $78.8, take partial for VWAP
	levels := []OrderLevel{
		{Price: 100.0, Qty: 0.1},  // $10
		{Price: 99.0, Qty: 0.2},   // $19.80
		{Price: 98.0, Qty: 0.5},   // $49
	}

	price, qty, depth, levelsUsed := calcWeightedSide(levels, 50.0)

	if levelsUsed != 3 {
		t.Errorf("expected 3 levels, got %d", levelsUsed)
	}
	// Total depth should be sum of all levels: $10 + $19.80 + $49 = $78.80
	expectedTotalDepth := 10.0 + 19.8 + 49.0
	if depth < (expectedTotalDepth - 0.01) || depth > (expectedTotalDepth + 0.01) {
		t.Errorf("expected depth ~$%.2f, got %f", expectedTotalDepth, depth)
	}
	// VWAP should be between 98 and 100
	if price < 98.0 || price > 100.0 {
		t.Errorf("expected VWAP between 98-100, got %f", price)
	}
	t.Logf("Multi-level: price=%.4f qty=%.6f depth=$%.2f levels=%d", price, qty, depth, levelsUsed)
}

func TestCalcWeightedSide_InsufficientDepth(t *testing.T) {
	// Total book is only $14.90 < $50 threshold
	levels := []OrderLevel{
		{Price: 100.0, Qty: 0.05},  // $5
		{Price: 99.0, Qty: 0.1},    // $9.90
	}

	price, qty, depth, levelsUsed := calcWeightedSide(levels, 50.0)

	// Should still return what we have, depth = total of all levels
	if levelsUsed != 2 {
		t.Errorf("expected 2 levels, got %d", levelsUsed)
	}
	expectedTotalDepth := 5.0 + 9.9
	if math.Abs(depth-expectedTotalDepth) > 0.01 {
		t.Errorf("expected depth $%.2f, got %f", expectedTotalDepth, depth)
	}
	t.Logf("Insufficient: price=%.4f qty=%.6f depth=$%.2f levels=%d", price, qty, depth, levelsUsed)
	_ = price
	_ = qty
}

func TestCalcWeightedSide_EmptyBook(t *testing.T) {
	levels := []OrderLevel{}

	price, qty, depth, levelsUsed := calcWeightedSide(levels, 50.0)

	if price != 0 || qty != 0 || depth != 0 || levelsUsed != 0 {
		t.Errorf("expected all zeros for empty book, got price=%f qty=%f depth=%f levels=%d",
			price, qty, depth, levelsUsed)
	}
}

func TestCalcEffectiveTOB_LatencyAlert(t *testing.T) {
	raw := &RawOrderbook{
		Exchange:   "test",
		Pair:       "BTC/USDT",
		TsExchange: time.Now().Add(-5 * time.Millisecond), // 5ms ago
		Bids: []OrderLevel{
			{Price: 50000.0, Qty: 1.0},
		},
		Asks: []OrderLevel{
			{Price: 50100.0, Qty: 1.0},
		},
	}

	// Set threshold to 1 microsecond — should always trigger alert
	tob := CalcEffectiveTOB(raw, 1, 50.0, 1)

	if !tob.LatencyAlert {
		t.Error("expected latency alert with 1μs threshold")
	}

	// Set threshold to 1 second — should never trigger
	tob2 := CalcEffectiveTOB(raw, 1, 50.0, 1_000_000)

	if tob2.LatencyAlert {
		t.Error("unexpected latency alert with 1s threshold")
	}
}

func TestCalcEffectiveTOB_BidAskCorrectness(t *testing.T) {
	raw := &RawOrderbook{
		Exchange:   "test",
		Pair:       "ETH/USDT",
		TsExchange: time.Now(),
		Bids: []OrderLevel{
			{Price: 3000.0, Qty: 0.01},  // $30 — not enough
			{Price: 2999.0, Qty: 0.01},  // $29.99 — now $59.99
		},
		Asks: []OrderLevel{
			{Price: 3001.0, Qty: 0.02},  // $60.02 — enough
			{Price: 3002.0, Qty: 1.0},
		},
	}

	tob := CalcEffectiveTOB(raw, 1, 50.0, 50000)

	// Bid should need 2 levels
	if tob.BidLevels != 2 {
		t.Errorf("expected bid_levels=2, got %d", tob.BidLevels)
	}

	// Ask should need 1 level (0.02 * 3001 = $60.02 > $50)
	if tob.AskLevels != 1 {
		t.Errorf("expected ask_levels=1, got %d", tob.AskLevels)
	}

	// Bid VWAP should be between 2999 and 3000
	if tob.BidPrice < 2999.0 || tob.BidPrice > 3000.0 {
		t.Errorf("expected bid VWAP between 2999-3000, got %f", tob.BidPrice)
	}

	// Ask price should be 3001 (single level)
	if math.Abs(tob.AskPrice-3001.0) > 0.01 {
		t.Errorf("expected ask price ~3001, got %f", tob.AskPrice)
	}

	t.Logf("ETH TOB: bid=%f (%d levels, $%.0f) ask=%f (%d levels, $%.0f)",
		tob.BidPrice, tob.BidLevels, tob.BidDepthUSD,
		tob.AskPrice, tob.AskLevels, tob.AskDepthUSD)
}

// Benchmark — verify processing speed meets <50μs target
func BenchmarkCalcEffectiveTOB(b *testing.B) {
	// Realistic orderbook: 20 levels each side
	bids := make([]OrderLevel, 20)
	asks := make([]OrderLevel, 20)
	for i := 0; i < 20; i++ {
		bids[i] = OrderLevel{Price: 50000.0 - float64(i)*10, Qty: 0.001}
		asks[i] = OrderLevel{Price: 50000.0 + float64(i)*10, Qty: 0.001}
	}

	raw := &RawOrderbook{
		Exchange:   "bench",
		Pair:       "BTC/USDT",
		TsExchange: time.Now(),
		Bids:       bids,
		Asks:       asks,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		CalcEffectiveTOB(raw, 1, 50.0, 50000)
	}
}

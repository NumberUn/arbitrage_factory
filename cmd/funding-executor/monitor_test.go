package main

import (
	"context"
	"sync"
	"testing"
	"time"
)

// =============================================================================
// Tests for the monitor's Tier-1 triggers and funding crystallization.
// We invoke monitorOne directly so each test runs in milliseconds with no
// background ticker.
// =============================================================================

// holdingPos seeds a holding position into the mock store and returns it.
func holdingPos(t *testing.T, ms *mockStore) *ArbPosition {
	t.Helper()
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 1000,
	})
	_ = ms.MarkHolding(context.Background(), id, 0.5, 0.5, 2000, 2000, 2.0)
	pos, _ := ms.GetPosition(context.Background(), id)
	return pos
}

func TestMonitor_MarginBreachLong(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	// Long margin used = 90, maintenance = 100 → 0.9 > 0.8 threshold.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, MarginUsedUSD: 90, MaintenanceMargin: 100}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, MarginUsedUSD: 10, MaintenanceMargin: 100}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	// Both close orders succeed (so URGENT close completes cleanly).
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "C1", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "C2", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}

	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	monitorOne(context.Background(), d, *pos, mu, cache)

	cur := ms.positions[pos.ID]
	if cur.Status != "closed" {
		t.Errorf("status=%q want closed", cur.Status)
	}
	if cur.CloseReason != "margin_breach_long" {
		t.Errorf("reason=%q want margin_breach_long", cur.CloseReason)
	}
}

func TestMonitor_FundingFlipShort(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	// Margins healthy.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, MarginUsedUSD: 10, MaintenanceMargin: 100}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, MarginUsedUSD: 10, MaintenanceMargin: 100}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 8}

	// 3 consecutive non-positive shorts → flip detected.
	ms.shortRates["bitmex"] = []float64{-0.0002, 0, -0.0001}

	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "C1", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "C2", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}

	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	monitorOne(context.Background(), d, *pos, mu, cache)

	cur := ms.positions[pos.ID]
	if cur.CloseReason != "funding_flip_short" {
		t.Errorf("reason=%q want funding_flip_short", cur.CloseReason)
	}
}

func TestMonitor_FundingCrystallization(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	// Margins healthy, no Tier-1 trigger.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, MarginUsedUSD: 10, MaintenanceMargin: 100}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, MarginUsedUSD: 10, MaintenanceMargin: 100}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	// Short leg crystallization: rate=0.0003, size 0.5 ETH * entry 2000 = $1000 notional → +$0.30.
	t1 := time.Now().Add(-time.Hour)
	bm.lastPay = &FundingPayment{Ts: t1, Rate: 0.0003}

	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	monitorOne(context.Background(), d, *pos, mu, cache)

	if len(ms.payments) != 1 {
		t.Fatalf("expected 1 payment row, got %d", len(ms.payments))
	}
	got := ms.payments[0]
	if got.Exchange != "bitmex" {
		t.Errorf("exchange=%q want bitmex", got.Exchange)
	}
	want := 0.0003 * 1000.0
	if got.AmountUSD < want-0.001 || got.AmountUSD > want+0.001 {
		t.Errorf("amount=%f want ~%f", got.AmountUSD, want)
	}
	cur := ms.positions[pos.ID]
	if cur.TotalFundingReceivedUSD < want-0.001 || cur.TotalFundingReceivedUSD > want+0.001 {
		t.Errorf("total_funding=%f want ~%f", cur.TotalFundingReceivedUSD, want)
	}

	// Re-running with the SAME ts must NOT insert a duplicate.
	monitorOne(context.Background(), d, *pos, mu, cache)
	if len(ms.payments) != 1 {
		t.Errorf("duplicate inserted (got %d rows)", len(ms.payments))
	}
}

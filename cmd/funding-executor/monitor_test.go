package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// =============================================================================
// Tests for the monitor's tier framework, legacy Tier-1 triggers and funding
// crystallization. We invoke monitorOne directly so each test runs in
// milliseconds with no background ticker.
// =============================================================================

// holdingPos seeds a 2-leg holding position into the mock store and returns it.
func holdingPos(t *testing.T, ms *mockStore) *ArbPosition {
	t.Helper()
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 1000, Leverage: 1,
	})
	_ = ms.MarkHolding(context.Background(), id, 0.5, 0.5, 2000, 2000, 2.0)
	pos, _ := ms.GetPosition(context.Background(), id)
	return pos
}

// holdingPos3Leg seeds a 3-leg Scenario B holding position.
func holdingPos3Leg(t *testing.T, ms *mockStore) *ArbPosition {
	t.Helper()
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth-b", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 50, Leverage: 5,
		LegHedgeExchange: "bitmex", LegHedgeSymbol: "XBTUSDT",
	})
	_ = ms.MarkHolding(context.Background(), id, 0.125, 0.125, 2000, 2000, 2.0)
	_ = ms.MarkHoldingHedge(context.Background(), id, 0.0033, 75000)
	pos, _ := ms.GetPosition(context.Background(), id)
	return pos
}

// runMonitorOnce calls monitorOne with default thresholds and a fresh state.
func runMonitorOnce(d *deps, pos *ArbPosition) *marginState {
	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	monitorOne(context.Background(), d, *pos, mu, cache, st, marginThresholds{
		Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75,
		RedRecover: 0.50, RedCountdown: 30 * time.Minute,
	})
	return st
}

// TestSafeRatio_FreshHealthyOpenStaysGreen pins the bug-1 regression: a freshly
// opened 5× position (Position #14: dYdX equity $48, MaintenanceMargin $5.40)
// must yield danger pct ≈ 0.1125 → tier GREEN, NOT trip HardStop.
func TestSafeRatio_FreshHealthyOpenStaysGreen(t *testing.T) {
	pos := &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 48, MaintenanceMargin: 5.40}
	got := safeRatio(pos)
	want := 5.40 / 48.0
	if got < want-0.0001 || got > want+0.0001 {
		t.Errorf("safeRatio = %.6f, want ~%.6f", got, want)
	}
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75}
	if tier := classifyTier(got, th); tier != TierGreen {
		t.Errorf("classifyTier(%.4f) = %s, want GREEN (Position #14 fresh-open regression)", got, tier)
	}
}

// TestSafeRatio_NilOrZeroEquity covers the NaN / zero-equity guards.
func TestSafeRatio_NilOrZeroEquity(t *testing.T) {
	if got := safeRatio(nil); got != 0 {
		t.Errorf("safeRatio(nil) = %v, want 0", got)
	}
	if got := safeRatio(&PositionInfo{EquityUSD: 0, MaintenanceMargin: 5}); got != 0 {
		t.Errorf("safeRatio(equity=0) = %v, want 0", got)
	}
	if got := safeRatio(&PositionInfo{EquityUSD: -10, MaintenanceMargin: 5}); got != 0 {
		t.Errorf("safeRatio(equity<0) = %v, want 0", got)
	}
}

func TestMonitor_HardStopOnHighMargin(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	// Long danger pct = MM/equity = 90/100 = 0.9 > 0.75 hardstop.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 90}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 10}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	// Both close orders succeed (so HARD_STOP close completes cleanly).
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "C1", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "C2", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}

	runMonitorOnce(d, pos)

	cur := ms.positions[pos.ID]
	if cur.Status != "closed" {
		t.Errorf("status=%q want closed", cur.Status)
	}
	if cur.CloseReason != "margin_hard_stop" {
		t.Errorf("reason=%q want margin_hard_stop", cur.CloseReason)
	}
}

func TestMonitor_FundingFlipShort(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	// Margins healthy: danger pct = 10/100 = 0.10 → GREEN.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 10}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 10}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 8}

	// 3 consecutive non-positive shorts → flip detected.
	ms.shortRates["bitmex"] = []float64{-0.0002, 0, -0.0001}

	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "C1", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "C2", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}

	runMonitorOnce(d, pos)

	cur := ms.positions[pos.ID]
	if cur.CloseReason != "funding_flip_short" {
		t.Errorf("reason=%q want funding_flip_short", cur.CloseReason)
	}
}

func TestMonitor_FundingCrystallization(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	// Margins healthy, no Tier-1 trigger.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 10}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 10}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	// Short leg crystallization: rate=0.0003, size 0.5 ETH * entry 2000 = $1000 notional → +$0.30.
	t1 := time.Now().Add(-time.Hour)
	bm.lastPay = &FundingPayment{Ts: t1, Rate: 0.0003}

	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 30 * time.Minute}
	monitorOne(context.Background(), d, *pos, mu, cache, st, th)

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
	monitorOne(context.Background(), d, *pos, mu, cache, st, th)
	if len(ms.payments) != 1 {
		t.Errorf("duplicate inserted (got %d rows)", len(ms.payments))
	}
}

// =============================================================================
// T-091: tier framework tests.
// =============================================================================

func TestMonitor_TierTransitions(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}
	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 100 * time.Millisecond}

	step := func(longPct float64) MarginTier {
		// Danger pct = MaintenanceMargin / EquityUSD; equity=100, MM=longPct*100.
		dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: longPct * 100}
		bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 1}
		monitorOne(context.Background(), d, *pos, mu, cache, st, th)
		return st.tier
	}

	if got := step(0.10); got != TierGreen {
		t.Errorf("expected GREEN at 10%%, got %s", got)
	}
	if got := step(0.35); got != TierYellow {
		t.Errorf("expected YELLOW at 35%%, got %s", got)
	}
	if got := step(0.50); got != TierOrange {
		t.Errorf("expected ORANGE at 50%%, got %s", got)
	}
	if got := step(0.65); got != TierRed {
		t.Errorf("expected RED at 65%%, got %s", got)
	}
	// Drop back below RED → tier returns to ORANGE.
	if got := step(0.50); got != TierOrange {
		t.Errorf("expected ORANGE after recovery, got %s", got)
	}
}

func TestMonitor_RedCountdownTriggersPartialClose(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos3Leg(t, ms)

	bm.positions = map[string]*PositionInfo{
		"ETHUSD":  {Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 5},
		"XBTUSDT": {Symbol: "XBTUSDT", MarkPrice: 75000, EquityUSD: 100, MaintenanceMargin: 1},
	}
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 65}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	// All 3 partial-close orders succeed.
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "PL", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled"}}}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD":  {{res: &OrderResult{OrderID: "PS", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled"}}},
		"XBTUSDT": {{res: &OrderResult{OrderID: "PH", FilledSize: 0.00165, FilledPrice: 75000, Status: "filled"}}},
	}

	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	// Use a very short countdown so partial close fires on the 2nd tick.
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 1 * time.Millisecond}

	// First tick: enter RED, arm countdown.
	monitorOne(context.Background(), d, *pos, mu, cache, st, th)
	if st.tier != TierRed {
		t.Fatalf("after 1st tick tier=%s want RED", st.tier)
	}
	time.Sleep(5 * time.Millisecond) // let countdown expire

	// Second tick: countdown expired → partial close.
	pos2, _ := ms.GetPosition(context.Background(), pos.ID)
	monitorOne(context.Background(), d, *pos2, mu, cache, st, th)

	cur := ms.positions[pos.ID]
	if cur.PartialCloseCount != 1 {
		t.Errorf("partial_close_count=%d want 1", cur.PartialCloseCount)
	}
	if cur.LegLongSize >= 0.125 {
		t.Errorf("long not reduced: got %f want < 0.125", cur.LegLongSize)
	}
}

func TestMonitor_HardStopOverridesCountdown(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	// Tick 1: RED (long danger pct = 65/100 = 0.65).
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 65}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 5}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 30 * time.Minute}

	monitorOne(context.Background(), d, *pos, mu, cache, st, th)
	if st.tier != TierRed {
		t.Fatalf("tier=%s want RED", st.tier)
	}

	// Tick 2: HARD_STOP (danger pct = 80/100 = 0.80) — full close orders queued.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 80}
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "C1", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "C2", FilledSize: 0.5, FilledPrice: 2000, Status: "filled"}}}
	pos2, _ := ms.GetPosition(context.Background(), pos.ID)
	monitorOne(context.Background(), d, *pos2, mu, cache, st, th)

	cur := ms.positions[pos.ID]
	if cur.Status != "closed" {
		t.Errorf("status=%q want closed", cur.Status)
	}
	if cur.CloseReason != "margin_hard_stop" {
		t.Errorf("reason=%q want margin_hard_stop", cur.CloseReason)
	}
}

func TestMonitor_RedRecoversBeforeCountdown(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 5}

	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 30 * time.Minute}

	// Tick 1: RED (danger pct = 65/100 = 0.65).
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 65}
	monitorOne(context.Background(), d, *pos, mu, cache, st, th)
	if st.tier != TierRed {
		t.Fatalf("tier=%s want RED", st.tier)
	}

	// Tick 2: danger pct recovers to 40/100 = 0.40 → tier drops to YELLOW, no partial close.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 40}
	pos2, _ := ms.GetPosition(context.Background(), pos.ID)
	monitorOne(context.Background(), d, *pos2, mu, cache, st, th)

	if st.tier != TierYellow {
		t.Errorf("tier=%s want YELLOW after recovery", st.tier)
	}
	cur := ms.positions[pos.ID]
	if cur.PartialCloseCount != 0 {
		t.Errorf("partial_close_count=%d want 0 (no close should have happened)", cur.PartialCloseCount)
	}
	if cur.Status == "closed" {
		t.Errorf("position should not be closed; got status=%s", cur.Status)
	}
}

// =============================================================================
// T-092: projected-APR helper + enriched funding-event message tests.
// =============================================================================

// approx is a small helper for floating-point comparison in projection tests.
func approx(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if got < want-tol || got > want+tol {
		t.Errorf("%s = %.6f, want ~%.6f (tol=%.6f)", name, got, want, tol)
	}
}

func TestProjectedAPR_2LegHappyPath(t *testing.T) {
	ms := newMockStore()
	now := time.Now()
	// dydx ETH long: rate = -0.0001/h (we receive when negative on long leg).
	ms.setLiveFundingRow("dydx", "ETH", -0.0001, 1, now)
	// bitmex ETH short: rate = +0.0003/8h (we receive when positive on short leg).
	ms.setLiveFundingRow("bitmex", "ETH", 0.0003, 8, now)

	pos := &ArbPosition{
		ID: 7, ComboName: "dydx-bitmex-eth", NotionalUSD: 1000, Leverage: 1,
	}
	spec, _ := resolveCombo("dydx-bitmex-eth")

	gross, net, perLeg, info, noData, err := projectedAPR(context.Background(), ms, pos, spec, 0)
	if err != nil {
		t.Fatalf("projectedAPR err: %v", err)
	}
	if noData {
		t.Fatalf("expected noData=false")
	}
	if len(info) != 2 {
		t.Fatalf("info len=%d want 2", len(info))
	}

	// Long leg APR (raw): -0.0001 * 24 * 365 = -0.876 → -87.6%.
	// Short leg APR (raw): 0.0003 * (24/8) * 365 = 0.32850 → 32.85% × 100? Wait let me recompute.
	// 0.0003 * 3 * 365 = 0.3285 → 32.85% APR.
	approx(t, "perLeg.long", perLeg["long"], -87.6, 0.1)
	approx(t, "perLeg.short", perLeg["short"], 32.85, 0.05)

	// gross = sign*apr weighted by capital fraction (each leg = 1/2).
	// long contrib: -1 * -0.876 * 0.5 * 100 = 43.8
	// short contrib: +1 * 0.3285 * 0.5 * 100 = 16.425
	// gross = 43.8 + 16.425 = 60.225%
	approx(t, "gross", gross, 60.225, 0.05)
	// net = gross - 2.43
	approx(t, "net", net, 57.795, 0.05)

	// Both legs in our favor.
	for _, l := range info {
		if !l.inOurFavor() {
			t.Errorf("leg %s should be in our favor", l.Role)
		}
	}
}

func TestProjectedAPR_3LegHappyPath(t *testing.T) {
	ms := newMockStore()
	now := time.Now()
	ms.setLiveFundingRow("dydx", "ETH", -0.0001, 1, now)
	ms.setLiveFundingRow("bitmex", "ETH", 0.0003, 8, now)
	// hedge XBTUSDT short on bitmex — small positive funding favors short.
	ms.setLiveFundingRow("bitmex", "BTC_USDT", 0.0001, 8, now)

	pos := &ArbPosition{
		// T-127: NotionalUSD = leveraged leg notional (capital 50 × leverage 5).
		ID: 8, ComboName: "dydx-bitmex-eth-b", NotionalUSD: 250, Leverage: 5,
	}
	spec, _ := resolveCombo("dydx-bitmex-eth-b")

	gross, net, perLeg, info, noData, err := projectedAPR(context.Background(), ms, pos, spec, 0)
	if err != nil {
		t.Fatalf("projectedAPR err: %v", err)
	}
	if noData {
		t.Fatalf("expected noData=false")
	}
	if len(info) != 3 {
		t.Fatalf("info len=%d want 3", len(info))
	}

	// hedge raw APR = 0.0001 * 3 * 365 = 0.1095 → 10.95%.
	approx(t, "perLeg.hedge", perLeg["hedge"], 10.95, 0.05)

	// 3-leg fee drag = 3.65%.
	approx(t, "net-vs-gross", gross-net, threeLegFeeDragAPRPct, 0.001)

	// Each leg weight = 1/3.
	// long  contrib: -1 * -0.876 * (1/3) * 100 = 29.2
	// short contrib: +1 * 0.3285 * (1/3) * 100 ≈ 10.95
	// hedge contrib: +1 * 0.1095 * (1/3) * 100 ≈ 3.65
	// gross ≈ 29.2 + 10.95 + 3.65 = 43.8
	approx(t, "gross-3leg", gross, 43.8, 0.1)
}

func TestProjectedAPR_PartialData(t *testing.T) {
	ms := newMockStore()
	now := time.Now()
	// Only the long leg has scout data.
	ms.setLiveFundingRow("dydx", "ETH", -0.0001, 1, now)

	pos := &ArbPosition{ID: 9, ComboName: "dydx-bitmex-eth", NotionalUSD: 1000, Leverage: 1}
	spec, _ := resolveCombo("dydx-bitmex-eth")

	gross, _, perLeg, info, noData, err := projectedAPR(context.Background(), ms, pos, spec, 0)
	if err != nil {
		t.Fatalf("projectedAPR err: %v", err)
	}
	if !noData {
		t.Fatalf("expected noData=true")
	}
	if _, ok := perLeg["long"]; !ok {
		t.Errorf("perLeg missing 'long'")
	}
	if _, ok := perLeg["short"]; ok {
		t.Errorf("perLeg should NOT contain 'short' (no scout row)")
	}
	if gross == 0 {
		t.Errorf("gross should still reflect the long leg contribution")
	}
	hasMissing := false
	for _, l := range info {
		if !l.HasData {
			hasMissing = true
		}
	}
	if !hasMissing {
		t.Errorf("expected at least one info entry with HasData=false")
	}
}

func TestProjectedAPR_StaleData(t *testing.T) {
	ms := newMockStore()
	staleTs := time.Now().Add(-15 * time.Minute) // > 10 min stale threshold.
	freshTs := time.Now().Add(-30 * time.Second)
	ms.setLiveFundingRow("dydx", "ETH", -0.0001, 1, staleTs)
	ms.setLiveFundingRow("bitmex", "ETH", 0.0003, 8, freshTs)

	pos := &ArbPosition{ID: 10, ComboName: "dydx-bitmex-eth", NotionalUSD: 1000, Leverage: 1}
	spec, _ := resolveCombo("dydx-bitmex-eth")

	gross, _, _, info, noData, err := projectedAPR(context.Background(), ms, pos, spec, 0)
	if err != nil {
		t.Fatalf("projectedAPR err: %v", err)
	}
	if noData {
		t.Errorf("noData should be false (both legs have rows)")
	}
	if gross == 0 {
		t.Errorf("gross should be non-zero")
	}
	// The stale leg's PolledAt should be the older one — caller checks for stale.
	var oldest time.Time
	for _, l := range info {
		if oldest.IsZero() || l.PolledAt.Before(oldest) {
			oldest = l.PolledAt
		}
	}
	if time.Since(oldest) <= scoutStaleThreshold {
		t.Errorf("oldest polledAt %v should be > scoutStaleThreshold from now", oldest)
	}
}

func TestEnrichedFundingMessage_Format(t *testing.T) {
	pos := &ArbPosition{
		ID: 42, ComboName: "dydx-bitmex-eth-b", NotionalUSD: 50, Leverage: 5,
		TotalFundingReceivedUSD: 1.23,
	}
	spec, _ := resolveCombo("dydx-bitmex-eth-b")
	now := time.Now()
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 250.5, FreeUSD: 100.25, Currency: "USDC"}
	bmBal := &AccountBalance{
		Exchange: "bitmex", TotalEquityUSD: 320.0, FreeUSD: 200.0,
		BitmexBalanceXBtUSD: 200.0, BitmexBalanceUSDtUSD: 120.0, Currency: "MIXED",
	}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: -0.0001, IntervalHours: 1, APRPct: -87.6, NotionalUSD: 250, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.0003, IntervalHours: 8, APRPct: 32.85, NotionalUSD: 250, PolledAt: now, HasData: true},
		{Role: "hedge", Exchange: "bitmex", LegSymbol: "XBTUSDT", Sign: 1, Rate: 0.0001, IntervalHours: 8, APRPct: 10.95, NotionalUSD: 250, PolledAt: now, HasData: true},
	}
	// capitalDeployedUSD = dy.equity + bm.equity = 250.5 + 320 = 570.5.
	// hedgerAPRPct = 0.00012 * (24/8) * 365 * 100 = 13.14%.
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.0003, 0.075, 1.305, 50, 26*time.Hour,
		dyBal, bmBal, nil, nil,
		43.8, 40.15, info, false, now,
		570.5,
		13.14, true,
	)

	wants := []string{
		"Funding event — Position #42",
		"5× lev",
		"Exchange : bitmex (ETHUSD, interval 8h)",
		"Cumulative for this position",
		"Total funding received : $1.30",
		"Current balances (snapshot)",
		"dYdX     : equity $250.50, free $100.25",
		"BitMEX   : equity $320.00 (XBt $200.00 + USDt $120.00)",
		"Live projection (at current funding rates)",
		"Dydx ETH-USD",
		"Bitmex ETHUSD",
		"Bitmex XBTUSDT",
		"BTC hedger XBTUSD funding : +13.140% APR (standing hedge — separate P&L)",
		"Combined gross APR on capital : 43.80%",
		"Combined net APR on capital   : 40.15% (after 3-leg fee drag)",
		"Capital deployed : $570.50",
		"in our favor: yes",
	}
	for _, w := range wants {
		if !strings.Contains(msg, w) {
			t.Errorf("message missing %q\n--- full message ---\n%s", w, msg)
		}
	}
}

func TestEnrichedFundingMessage_DegradedMode(t *testing.T) {
	pos := &ArbPosition{
		ID: 43, ComboName: "dydx-bitmex-eth", NotionalUSD: 100, Leverage: 1,
		TotalFundingReceivedUSD: 0,
	}
	spec, _ := resolveCombo("dydx-bitmex-eth")
	now := time.Now()
	// Short balance fetch failed; long succeeded.
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 100, FreeUSD: 100, Currency: "USDC"}
	bmErr := errors.New("bitmex 503 unavailable")

	// Only long leg has scout data — partial.
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: -0.0001, IntervalHours: 1, APRPct: -87.6, NotionalUSD: 100, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, NotionalUSD: 100, HasData: false},
	}
	// Degraded: bitmex balance fetch failed, so capital_deployed = dy.equity only.
	// No hedger row → display omitted.
	msg := formatEnrichedFundingMessage(
		pos, spec, "dydx", "ETH-USD", 1,
		-0.0001, 0.01, 0.01, 100, 1*time.Hour,
		dyBal, nil, nil, bmErr,
		0, 0, info, true, now,
		100.0,
		0, false,
	)

	wants := []string{
		"BitMEX   : error fetching balance:",
		"Bitmex ETHUSD  funding : N/A (no scout data yet)",
		"Combined: incomplete data (only 1/2 legs polled)",
	}
	for _, w := range wants {
		if !strings.Contains(msg, w) {
			t.Errorf("degraded message missing %q\n--- full message ---\n%s", w, msg)
		}
	}
}

// TestProjectedAPR_Position14_CapitalDeployed pins the bug-2 regression:
// for Position #14 inputs (dydx $48.24, bitmex $92.61, leveraged leg notional
// $179.95, short funding 0.034%/8h), Capital deployed must be $140.85 and
// gross APR must be ≈ 47.6% — NOT the 6.07% produced by the legacy
// 2×notional×leverage denominator that double-counted leverage.
//
// T-127: NotionalUSD is the LEVERAGED leg notional per T-101 (see
// lifecycle.go store comment). The previous test fixture set NotionalUSD =
// 35.99 (capital input) and relied on projectedAPR multiplying by leverage,
// which masked the very ×leverage inflation T-127 removed. Updated to set
// NotionalUSD = 179.95 directly, matching production semantics.
func TestProjectedAPR_Position14_CapitalDeployed(t *testing.T) {
	ms := newMockStore()
	now := time.Now()
	// Long leg has zero funding (Position #14 was opened on a 0-rate dYdX hour
	// — only the short leg drove the projection); short leg pays positive.
	ms.setLiveFundingRow("dydx", "ETH", 0, 1, now)
	ms.setLiveFundingRow("bitmex", "ETH", 0.00034, 8, now)

	pos := &ArbPosition{
		ID: 14, ComboName: "dydx-bitmex-eth", NotionalUSD: 179.95, Leverage: 5,
	}
	spec, _ := resolveCombo("dydx-bitmex-eth")

	const capitalDeployed = 48.24 + 92.61 // = 140.85
	gross, _, _, _, _, err := projectedAPR(context.Background(), ms, pos, spec, capitalDeployed)
	if err != nil {
		t.Fatalf("projectedAPR err: %v", err)
	}

	// legNotional = NotionalUSD = 179.95 (already leveraged per T-101).
	// short_apr  = 0.00034 * 3 * 365 = 0.3723 (decimal)
	// gross      = 1 * 0.3723 * (179.95 / 140.85) * 100 = 47.566...%
	const want = 47.566
	if gross < want-0.1 || gross > want+0.1 {
		t.Errorf("gross APR on capital = %.4f, want ~%.4f%% (Position #14 bug-2 regression)", gross, want)
	}

	// Render the full message and assert "Capital deployed : $140.85".
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 48.24, FreeUSD: 48.24, Currency: "USDC"}
	bmBal := &AccountBalance{Exchange: "bitmex", TotalEquityUSD: 92.61, FreeUSD: 90, Currency: "XBt"}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: 0, IntervalHours: 1, APRPct: 0, NotionalUSD: 179.95, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.00034, IntervalHours: 8, APRPct: 37.23, NotionalUSD: 179.95, PolledAt: now, HasData: true},
	}
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.00034, 0.0612, 0.0612, 35.99, 0,
		dyBal, bmBal, nil, nil,
		gross, gross-twoLegFeeDragAPRPct, info, false, now,
		capitalDeployed,
		0, false,
	)
	if !strings.Contains(msg, "Capital deployed : $140.85") {
		t.Errorf("message missing 'Capital deployed : $140.85'\n--- full message ---\n%s", msg)
	}
}

// TestEnrichedFundingMessage_HedgerLineOmittedWithoutData asserts bug-3
// negative case: no hedger row → no XBTUSD funding line in the projection.
func TestEnrichedFundingMessage_HedgerLineOmittedWithoutData(t *testing.T) {
	pos := &ArbPosition{ID: 50, ComboName: "dydx-bitmex-eth", NotionalUSD: 100, Leverage: 1}
	spec, _ := resolveCombo("dydx-bitmex-eth")
	now := time.Now()
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 50, FreeUSD: 50, Currency: "USDC"}
	bmBal := &AccountBalance{Exchange: "bitmex", TotalEquityUSD: 50, FreeUSD: 50, Currency: "XBt"}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: -0.0001, IntervalHours: 1, APRPct: -87.6, NotionalUSD: 100, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.0003, IntervalHours: 8, APRPct: 32.85, NotionalUSD: 100, PolledAt: now, HasData: true},
	}
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.0003, 0.03, 0.03, 100, time.Hour,
		dyBal, bmBal, nil, nil,
		60.225, 57.795, info, false, now,
		100.0,
		0, false,
	)
	if strings.Contains(msg, "BTC hedger XBTUSD funding") {
		t.Errorf("hedger line should be omitted when no data; got:\n%s", msg)
	}
}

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
		// T-137: leg sizes/prices feed the new "Open positions (legs)" block.
		LegLongSize: 0.0780, LegLongEntryPrice: 2305.30,
		LegShortSize: 0.0780, LegShortEntryPrice: 2305.84,
		LegHedgeSize: 0.0033, LegHedgeEntryPrice: 75000,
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

	// T-132: Capital section restructured + All-in APR lines added.
	// holdDur = 26h ≥ 24h gate so Effective APR on capital prints a value.
	wants := []string{
		"Funding event — Position #42",
		"5× lev",
		"Exchange : bitmex (ETHUSD, interval 8h)",
		"Cumulative for this position",
		"Total funding received : $1.30",
		"Effective APR on capital (running):",
		// T-137: Open-positions block precedes the Capital snapshot.
		"Open positions (legs)",
		"  Long  dYdX   ETH-USD : 0.0780 ETH @ $2305.30 entry",
		"  Short BitMEX ETHUSD  : 0.0780 ETH @ $2305.84 entry",
		"  Hedge BitMEX XBTUSDT : 0.0033 BTC @ $75000.00 entry",
		"Capital (snapshot)",
		"dYdX                : $250.50 (USDC)",
		"BitMEX USDt         : $120.00",
		"BitMEX XBt          : $200.00  (also collateralizes XBTUSD hedger)",
		"Total deployed      : $570.50",
		"Live projection (at current funding rates)",
		"Dydx ETH-USD",
		"Bitmex ETHUSD",
		"Bitmex XBTUSDT",
		"BTC hedger XBTUSD funding : +13.140% APR (standing hedge — separate P&L)",
		"Combined gross APR on capital : 43.80%",
		"Combined net APR on capital   : 40.15% (after 3-leg fee drag)",
		// T-132 (bug 3): All-in APR including hedger drag.
		// hedger_drag_apr = 13.14 * 200 / 570.5 = 4.6065%
		// all_in_gross = 43.80 + 4.6065 = 48.41%
		// all_in_net   = 40.15 + 4.6065 = 44.76%
		"Hedger drag (XBTUSD on $200 hedger)",
		"All-in APR (gross incl. hedger)      : 48.41% APR",
		"All-in APR (net  incl. hedger + fees): 44.76% APR",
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
		// T-137: leg sizes/prices feed the new "Open positions (legs)" block.
		LegLongSize: 0.05, LegLongEntryPrice: 2000,
		LegShortSize: 0.05, LegShortEntryPrice: 2001,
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

	// T-132: Capital section labels now wider; BitMEX error line widened to match.
	// T-137: Open-positions block prints regardless of balance/scout failures.
	wants := []string{
		"BitMEX              : error fetching balance:",
		"Bitmex ETHUSD  funding : N/A (no scout data yet)",
		"Combined: incomplete data (only 1/2 legs polled)",
		"Open positions (legs)",
		"  Long  dYdX   ETH-USD : 0.0500 ETH @ $2000.00 entry",
		"  Short BitMEX ETHUSD  : 0.0500 ETH @ $2001.00 entry",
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
	// T-132 (bug 4): Capital section restructured — Total deployed line replaces Capital deployed.
	if !strings.Contains(msg, "Total deployed      : $140.85") {
		t.Errorf("message missing 'Total deployed      : $140.85'\n--- full message ---\n%s", msg)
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

// =============================================================================
// T-132 — funding-event message rendering bug fixes.
// =============================================================================

// TestEffectiveAPROnCapital pins the bug-1+2 semantics: APR is denominated in
// capital deployed (not per-leg notional) and gated to >= 24h hold.
func TestEffectiveAPROnCapital(t *testing.T) {
	cases := []struct {
		name      string
		funding   float64
		capital   float64
		holdHours float64
		wantOK    bool
		wantAPR   float64 // only checked when wantOK
	}{
		// 24h hold, $1 funding on $100 capital → 1% × 365.25 = 365.25% APR.
		{"happy_24h", 1.0, 100.0, 24.0, true, 365.25},
		// 30d hold, $30 funding on $100 capital → 30% × (365.25*24/720) = 365.25% APR.
		{"happy_30d", 30.0, 100.0, 30 * 24, true, 365.25},
		// T-132 (bug 2): 23.99h hold is below the 24h gate.
		{"below_24h_gate", 1.0, 100.0, 23.99, false, 0},
		{"exactly_1h", 0.05, 100.0, 1.0, false, 0},
		// Capital unknown / zero → not meaningful.
		{"zero_capital", 1.0, 0.0, 48.0, false, 0},
		{"negative_capital", 1.0, -10.0, 48.0, false, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := effectiveAPROnCapital(tc.funding, tc.capital, tc.holdHours)
			if ok != tc.wantOK {
				t.Fatalf("ok=%v want %v (apr=%.4f)", ok, tc.wantOK, got)
			}
			if tc.wantOK {
				approx(t, "apr", got, tc.wantAPR, 0.05)
			}
		})
	}
}

// TestEnrichedFundingMessage_AllInAPRWithHedger asserts bug-3: when a hedger
// row is present and BitMEX XBt wallet has equity, "All-in APR (incl. hedger
// drag)" lines appear with the correct values.
func TestEnrichedFundingMessage_AllInAPRWithHedger(t *testing.T) {
	pos := &ArbPosition{
		ID: 60, ComboName: "dydx-bitmex-eth", NotionalUSD: 179.95, Leverage: 5,
		TotalFundingReceivedUSD: 0.061,
	}
	spec, _ := resolveCombo("dydx-bitmex-eth")
	now := time.Now()
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 54.28, FreeUSD: 54.28, Currency: "USDC"}
	bmBal := &AccountBalance{
		Exchange: "bitmex", TotalEquityUSD: 86.19, FreeUSD: 86.19,
		BitmexBalanceXBtUSD: 86.19, BitmexBalanceUSDtUSD: 0, Currency: "XBt",
	}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: 0, IntervalHours: 1, APRPct: 0, NotionalUSD: 179.95, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.00034, IntervalHours: 8, APRPct: 37.23, NotionalUSD: 179.95, PolledAt: now, HasData: true},
	}
	const capitalDeployed = 54.28 + 86.19 // 140.47
	const gross = 47.65
	const net = 45.22
	const hedgerAPR = -20.5 // negative XBTUSD funding → drag for short hedger
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.00034, 0.061, 0.061, 35.99, 26*time.Hour,
		dyBal, bmBal, nil, nil,
		gross, net, info, false, now,
		capitalDeployed,
		hedgerAPR, true,
	)

	// hedger_drag = -20.5 * 86.19 / 140.47 = -12.581%
	// all_in_gross = 47.65 + (-12.581) = 35.07%
	// all_in_net   = 45.22 + (-12.581) = 32.64%
	wants := []string{
		"BitMEX XBt          : $86.19  (also collateralizes XBTUSD hedger)",
		"BTC hedger XBTUSD funding : -20.500% APR (standing hedge — separate P&L)",
		"Hedger drag (XBTUSD on $86 hedger)",
		"All-in APR (gross incl. hedger)      : 35.07% APR",
		"All-in APR (net  incl. hedger + fees): 32.64% APR",
	}
	for _, w := range wants {
		if !strings.Contains(msg, w) {
			t.Errorf("message missing %q\n--- full message ---\n%s", w, msg)
		}
	}
}

// TestEnrichedFundingMessage_AllInAPROmittedWithoutXBtWallet asserts bug-3
// negative case: hedger has data but the BitMEX XBt wallet is empty (e.g.
// account is all-USDt) → All-in lines are skipped.
func TestEnrichedFundingMessage_AllInAPROmittedWithoutXBtWallet(t *testing.T) {
	pos := &ArbPosition{ID: 61, ComboName: "dydx-bitmex-eth", NotionalUSD: 100, Leverage: 1}
	spec, _ := resolveCombo("dydx-bitmex-eth")
	now := time.Now()
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 50, Currency: "USDC"}
	bmBal := &AccountBalance{
		Exchange: "bitmex", TotalEquityUSD: 50, BitmexBalanceUSDtUSD: 50, Currency: "USDt",
	}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: -0.0001, IntervalHours: 1, APRPct: -87.6, NotionalUSD: 100, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.0003, IntervalHours: 8, APRPct: 32.85, NotionalUSD: 100, PolledAt: now, HasData: true},
	}
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.0003, 0.03, 0.03, 100, 30*time.Hour,
		dyBal, bmBal, nil, nil,
		60.225, 57.795, info, false, now,
		100.0,
		13.14, true,
	)
	// Hedger row line is shown (the existing T-125 separate-P&L line) but the
	// All-in / Hedger drag lines must NOT be printed because the XBt wallet is 0.
	if !strings.Contains(msg, "BTC hedger XBTUSD funding") {
		t.Errorf("expected the existing 'BTC hedger XBTUSD funding' separate-P&L line; got:\n%s", msg)
	}
	if strings.Contains(msg, "All-in APR") {
		t.Errorf("All-in APR lines should be omitted when bitmex XBt wallet is 0; got:\n%s", msg)
	}
	if strings.Contains(msg, "Hedger drag") {
		t.Errorf("Hedger drag line should be omitted when bitmex XBt wallet is 0; got:\n%s", msg)
	}
}

// TestEnrichedFundingMessage_CapitalSectionComponents asserts bug-4: the
// Capital section renders per-exchange components followed by the Total
// deployed line, with no leverage-multiplied "free" column.
func TestEnrichedFundingMessage_CapitalSectionComponents(t *testing.T) {
	pos := &ArbPosition{ID: 70, ComboName: "dydx-bitmex-eth", NotionalUSD: 179.95, Leverage: 5}
	spec, _ := resolveCombo("dydx-bitmex-eth")
	now := time.Now()
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 54.28, FreeUSD: 99, Currency: "USDC"}
	bmBal := &AccountBalance{
		Exchange: "bitmex", TotalEquityUSD: 86.19, FreeUSD: 175.0,
		BitmexBalanceXBtUSD: 80.19, BitmexBalanceUSDtUSD: 6.0, Currency: "MIXED",
	}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: 0, IntervalHours: 1, APRPct: 0, NotionalUSD: 179.95, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.00034, IntervalHours: 8, APRPct: 37.23, NotionalUSD: 179.95, PolledAt: now, HasData: true},
	}
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.00034, 0.061, 0.061, 35.99, 30*time.Hour,
		dyBal, bmBal, nil, nil,
		47.6, 45.2, info, false, now,
		54.28+86.19,
		0, false,
	)
	wants := []string{
		"Capital (snapshot)",
		"dYdX                : $54.28 (USDC)",
		"BitMEX USDt         : $6.00",
		"BitMEX XBt          : $80.19  (also collateralizes XBTUSD hedger)",
		"Total deployed      : $140.47",
	}
	for _, w := range wants {
		if !strings.Contains(msg, w) {
			t.Errorf("message missing %q\n--- full message ---\n%s", w, msg)
		}
	}
	// Bug 5: BitMEX FreeUSD must NOT appear anywhere in the rendered message.
	if strings.Contains(msg, "free $175") || strings.Contains(msg, "free $99") {
		t.Errorf("free-collateral column should be dropped from Capital section; got:\n%s", msg)
	}
}

// TestEnrichedFundingMessage_CapitalSectionAllUSDt asserts the special case
// where bmBal has only USDt → only that BitMEX line renders.
func TestEnrichedFundingMessage_CapitalSectionAllUSDt(t *testing.T) {
	pos := &ArbPosition{ID: 71, ComboName: "dydx-bitmex-eth", NotionalUSD: 100, Leverage: 1}
	spec, _ := resolveCombo("dydx-bitmex-eth")
	now := time.Now()
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 50, Currency: "USDC"}
	bmBal := &AccountBalance{
		Exchange: "bitmex", TotalEquityUSD: 50, BitmexBalanceUSDtUSD: 50, Currency: "USDt",
	}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: -0.0001, IntervalHours: 1, APRPct: -87.6, NotionalUSD: 100, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.0003, IntervalHours: 8, APRPct: 32.85, NotionalUSD: 100, PolledAt: now, HasData: true},
	}
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.0003, 0.03, 0.03, 100, 30*time.Hour,
		dyBal, bmBal, nil, nil,
		60.225, 57.795, info, false, now,
		100.0,
		0, false,
	)
	if !strings.Contains(msg, "BitMEX USDt         : $50.00") {
		t.Errorf("expected single BitMEX USDt line; got:\n%s", msg)
	}
	if strings.Contains(msg, "BitMEX XBt") {
		t.Errorf("BitMEX XBt line should not appear when XBt wallet is 0; got:\n%s", msg)
	}
}

// =============================================================================
// T-137 — Open positions (legs) block in funding-event Telegram message.
// =============================================================================

// TestEnrichedFundingMessage_OpenPositions_2leg pins the new section's format
// on a clean 2-leg dydx-bitmex-eth fixture: header, two leg lines, and a
// guarantee that no spurious Hedge line appears.
func TestEnrichedFundingMessage_OpenPositions_2leg(t *testing.T) {
	pos := &ArbPosition{
		ID: 137, ComboName: "dydx-bitmex-eth", NotionalUSD: 100, Leverage: 1,
		LegLongSize: 0.0780, LegLongEntryPrice: 2305.30,
		LegShortSize: 0.0780, LegShortEntryPrice: 2305.84,
	}
	spec, _ := resolveCombo("dydx-bitmex-eth")
	now := time.Now()
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 50, Currency: "USDC"}
	bmBal := &AccountBalance{Exchange: "bitmex", TotalEquityUSD: 50, BitmexBalanceUSDtUSD: 50, Currency: "USDt"}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: -0.0001, IntervalHours: 1, APRPct: -87.6, NotionalUSD: 100, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.0003, IntervalHours: 8, APRPct: 32.85, NotionalUSD: 100, PolledAt: now, HasData: true},
	}
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.0003, 0.03, 0.03, 100, 30*time.Hour,
		dyBal, bmBal, nil, nil,
		60.225, 57.795, info, false, now,
		100.0,
		0, false,
	)
	wants := []string{
		"─────────────────\nOpen positions (legs)\n",
		"  Long  dYdX   ETH-USD : 0.0780 ETH @ $2305.30 entry\n",
		"  Short BitMEX ETHUSD  : 0.0780 ETH @ $2305.84 entry\n",
	}
	for _, w := range wants {
		if !strings.Contains(msg, w) {
			t.Errorf("2-leg open-positions block missing %q\n--- full message ---\n%s", w, msg)
		}
	}
	if strings.Contains(msg, "Hedge ") {
		t.Errorf("2-leg combo must not render a Hedge line; got:\n%s", msg)
	}
	// The Open-positions block must be inserted between the cumulative summary
	// and the Capital snapshot — pin that ordering.
	cumIdx := strings.Index(msg, "Cumulative for this position")
	openIdx := strings.Index(msg, "Open positions (legs)")
	capIdx := strings.Index(msg, "Capital (snapshot)")
	if cumIdx < 0 || openIdx < 0 || capIdx < 0 {
		t.Fatalf("required sections missing (cum=%d open=%d cap=%d)\n%s", cumIdx, openIdx, capIdx, msg)
	}
	if !(cumIdx < openIdx && openIdx < capIdx) {
		t.Errorf("section ordering wrong: cum=%d open=%d cap=%d (want cum < open < cap)\n%s",
			cumIdx, openIdx, capIdx, msg)
	}
}

// TestEnrichedFundingMessage_OpenPositions_3leg pins the new section on a
// 3-leg Scenario E (dydx-bitmex-eth-e) fixture: the hedge leg is XBTUSD
// inverse so its size is rendered as "-N contracts" rather than "BTC".
func TestEnrichedFundingMessage_OpenPositions_3leg(t *testing.T) {
	pos := &ArbPosition{
		ID: 138, ComboName: "dydx-bitmex-eth-e", NotionalUSD: 250, Leverage: 5,
		LegLongSize: 0.0780, LegLongEntryPrice: 2305.30,
		LegShortSize: 0.0780, LegShortEntryPrice: 2305.84,
		LegHedgeSize: 100, LegHedgeEntryPrice: 78131,
	}
	spec, _ := resolveCombo("dydx-bitmex-eth-e")
	now := time.Now()
	dyBal := &AccountBalance{Exchange: "dydx", TotalEquityUSD: 100, Currency: "USDC"}
	bmBal := &AccountBalance{Exchange: "bitmex", TotalEquityUSD: 100, BitmexBalanceXBtUSD: 100, Currency: "XBt"}
	info := []legAPRInfo{
		{Role: "long", Exchange: "dydx", LegSymbol: "ETH-USD", Sign: -1, Rate: -0.0001, IntervalHours: 1, APRPct: -87.6, NotionalUSD: 250, PolledAt: now, HasData: true},
		{Role: "short", Exchange: "bitmex", LegSymbol: "ETHUSD", Sign: 1, Rate: 0.0003, IntervalHours: 8, APRPct: 32.85, NotionalUSD: 250, PolledAt: now, HasData: true},
		{Role: "hedge", Exchange: "bitmex", LegSymbol: "XBTUSD", Sign: 1, Rate: 0.0001, IntervalHours: 8, APRPct: 10.95, NotionalUSD: 250, PolledAt: now, HasData: true},
	}
	msg := formatEnrichedFundingMessage(
		pos, spec, "bitmex", "ETHUSD", 8,
		0.0003, 0.075, 0.075, 250, 30*time.Hour,
		dyBal, bmBal, nil, nil,
		43.8, 40.15, info, false, now,
		200.0,
		0, false,
	)
	wants := []string{
		"Open positions (legs)\n",
		"  Long  dYdX   ETH-USD : 0.0780 ETH @ $2305.30 entry\n",
		"  Short BitMEX ETHUSD  : 0.0780 ETH @ $2305.84 entry\n",
		"  Hedge BitMEX XBTUSD  : -100 contracts @ $78131.00 entry\n",
	}
	for _, w := range wants {
		if !strings.Contains(msg, w) {
			t.Errorf("3-leg open-positions block missing %q\n--- full message ---\n%s", w, msg)
		}
	}
}

// TestOpenPositions_HedgeOmittedWhenZeroSize asserts the graceful-skip case:
// spec.HasHedge == true but p.LegHedgeSize == 0 (hedge leg never opened) →
// the Hedge line is suppressed rather than printing a misleading zero size.
func TestOpenPositions_HedgeOmittedWhenZeroSize(t *testing.T) {
	pos := &ArbPosition{
		ID: 139, ComboName: "dydx-bitmex-eth-b", NotionalUSD: 250, Leverage: 5,
		LegLongSize: 0.0780, LegLongEntryPrice: 2305.30,
		LegShortSize: 0.0780, LegShortEntryPrice: 2305.84,
		// LegHedgeSize intentionally 0 — hedge open failed.
	}
	spec, _ := resolveCombo("dydx-bitmex-eth-b")
	got := formatOpenPositionsBlock(spec, pos)
	if strings.Contains(got, "Hedge ") {
		t.Errorf("Hedge line must be suppressed when LegHedgeSize == 0; got:\n%s", got)
	}
	if !strings.Contains(got, "Long  dYdX   ETH-USD") {
		t.Errorf("Long leg missing; got:\n%s", got)
	}
	if !strings.Contains(got, "Short BitMEX ETHUSD") {
		t.Errorf("Short leg missing; got:\n%s", got)
	}
}

// TestFormatLegEntryPrice_SubDollar pins the 4-decimal precision rule for
// sub-dollar prices (e.g. SEI at $0.43 → "$0.4300") while keeping 2 decimals
// for ≥ $1 (e.g. ETH at $2305.30).
func TestFormatLegEntryPrice_SubDollar(t *testing.T) {
	cases := []struct {
		price float64
		want  string
	}{
		{2305.30, "$2305.30"},
		{1.00, "$1.00"},
		{0.99, "$0.9900"},
		{0.4300, "$0.4300"},
		{0.0001, "$0.0001"},
	}
	for _, tc := range cases {
		got := formatLegEntryPrice(tc.price)
		if got != tc.want {
			t.Errorf("formatLegEntryPrice(%v) = %q, want %q", tc.price, got, tc.want)
		}
	}
}

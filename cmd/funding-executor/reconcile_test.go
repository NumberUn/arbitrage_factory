package main

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

// =============================================================================
// T-100 — startup reconciliation + persisted tier state + dup-payment defense
// =============================================================================

// seedOpeningPos seeds a row directly in status='opening' for the given combo.
// This mimics the crash-between-insert-and-MarkHolding scenario.
func seedOpeningPos(t *testing.T, ms *mockStore, combo string, hasHedge bool) *ArbPosition {
	t.Helper()
	p := ArbPosition{
		ComboName: combo, ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 1000, Leverage: 1,
	}
	if hasHedge {
		p.LegHedgeExchange = "bitmex"
		p.LegHedgeSymbol = "XBTUSDT"
	}
	id, _ := ms.InsertOpeningPosition(context.Background(), p)
	pos, _ := ms.GetPosition(context.Background(), id)
	return pos
}

func TestReconcile_BothLegsFilled_PromotesToHolding(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := seedOpeningPos(t, ms, "dydx-bitmex-eth", false)

	// Both legs filled on-exchange at expected size 0.5 (notional 1000 / mark 2000).
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, Size: 0.5}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, Size: -0.5}

	if err := reconcileOnStartup(context.Background(), d); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	cur := ms.positions[pos.ID]
	if cur.Status != "holding" {
		t.Errorf("status=%q want holding", cur.Status)
	}
	if cur.LegLongSize == 0 || cur.LegShortSize == 0 {
		t.Errorf("leg sizes not stamped: long=%v short=%v", cur.LegLongSize, cur.LegShortSize)
	}
}

func TestReconcile_AsymmetricFill_TriggersSafetyNet(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := seedOpeningPos(t, ms, "dydx-bitmex-eth", false)

	// Long leg filled; short leg has no on-exchange position.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, Size: 0.5}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, Size: 0}

	// Safety net retries the dydx flatten — give it a successful response.
	dy.placeResps = []orderResp{
		{res: &OrderResult{OrderID: "F", FilledSize: 0.5, FilledPrice: 2001, Status: "filled"}},
	}

	if err := reconcileOnStartup(context.Background(), d); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	cur := ms.positions[pos.ID]
	if cur.Status != "failed" {
		t.Errorf("status=%q want failed", cur.Status)
	}
	if !strings.Contains(cur.CloseReason, "naked_open") {
		t.Errorf("close_reason=%q want contains 'naked_open'", cur.CloseReason)
	}
	// The flatten order should have been a reduce-only SELL on dydx.
	calls := dy.calls()
	if len(calls) == 0 {
		t.Fatalf("expected at least one dydx flatten call")
	}
	if !calls[0].ReduceOnly {
		t.Errorf("flatten must be ReduceOnly")
	}
	if calls[0].Side != SideSell {
		t.Errorf("flatten side=%v want SELL", calls[0].Side)
	}
}

func TestReconcile_NoLegsFilled_MarksFailed(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := seedOpeningPos(t, ms, "dydx-bitmex-eth", false)

	// No on-exchange position on either side.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, Size: 0}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, Size: 0}

	if err := reconcileOnStartup(context.Background(), d); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	cur := ms.positions[pos.ID]
	if cur.Status != "failed" {
		t.Errorf("status=%q want failed", cur.Status)
	}
	if cur.CloseReason != "reconcile_no_position" {
		t.Errorf("close_reason=%q want reconcile_no_position", cur.CloseReason)
	}
}

// =============================================================================
// Persisted tier state
// =============================================================================

func TestMonitor_TierStateHydratedOnStartup(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	// Pre-seed a RED tier-state row with a deadline in the PAST so the next
	// tick should fire a partial close (countdown already expired).
	deadline := time.Now().Add(-time.Minute)
	enteredAt := time.Now().Add(-31 * time.Minute)
	if err := ms.UpsertTierState(context.Background(), TierStateRow{
		PositionID:        pos.ID,
		Tier:              TierRed,
		EnteredAt:         enteredAt,
		CountdownDeadline: deadline,
		LastAlertSent:     enteredAt,
	}); err != nil {
		t.Fatalf("seed tier state: %v", err)
	}

	// Margin still RED (worst leg = long at 65/100 = 0.65) so the loaded state survives.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 65}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 5}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	// Partial-close orders for all legs (2-leg here).
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "PL", FilledSize: 0.25, FilledPrice: 2000, Status: "filled"}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "PS", FilledSize: 0.25, FilledPrice: 2000, Status: "filled"}}}

	// Simulate runMonitor's hydration step manually, then drive monitorOne.
	tierStates := map[int64]*marginState{}
	rows, err := d.store.LoadActiveTierStates(context.Background())
	if err != nil {
		t.Fatalf("load tier states: %v", err)
	}
	for _, r := range rows {
		tierStates[r.PositionID] = &marginState{
			tier:              r.Tier,
			enteredAt:         r.EnteredAt,
			countdownDeadline: r.CountdownDeadline,
			lastAlertSent:     r.LastAlertSent,
			activeEventID:     r.ActiveEventID,
		}
	}
	st, ok := tierStates[pos.ID]
	if !ok {
		t.Fatalf("hydration didn't include position %d", pos.ID)
	}
	if st.tier != TierRed {
		t.Errorf("hydrated tier=%s want RED", st.tier)
	}
	if !st.countdownDeadline.Equal(deadline) {
		t.Errorf("hydrated deadline=%v want %v", st.countdownDeadline, deadline)
	}

	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 30 * time.Minute}
	monitorOne(context.Background(), d, *pos, mu, cache, st, th)

	cur := ms.positions[pos.ID]
	if cur.PartialCloseCount != 1 {
		t.Errorf("partial_close_count=%d want 1 (countdown should have used the hydrated past deadline)",
			cur.PartialCloseCount)
	}
}

func TestMonitor_TierStatePersistedOnTransition(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 5}

	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 30 * time.Minute}

	// Step into ORANGE: long danger pct = 50/100 = 0.50.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 50}
	monitorOne(context.Background(), d, *pos, mu, cache, st, th)
	if st.tier != TierOrange {
		t.Fatalf("after orange tick, tier=%s want ORANGE", st.tier)
	}
	if got, ok := ms.tierStates[pos.ID]; !ok || got.Tier != TierOrange {
		t.Errorf("ORANGE row not persisted: got=%+v ok=%v", got, ok)
	}

	// Step up into RED: long danger pct = 65/100 = 0.65.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 65}
	pos2, _ := ms.GetPosition(context.Background(), pos.ID)
	monitorOne(context.Background(), d, *pos2, mu, cache, st, th)
	if st.tier != TierRed {
		t.Fatalf("after red tick, tier=%s want RED", st.tier)
	}
	got, ok := ms.tierStates[pos.ID]
	if !ok {
		t.Fatalf("RED row not persisted")
	}
	if got.Tier != TierRed {
		t.Errorf("persisted tier=%s want RED", got.Tier)
	}
	if got.CountdownDeadline.IsZero() {
		t.Errorf("persisted countdown_deadline is zero; expected non-zero on RED")
	}
}

func TestMonitor_TierStateClearedOnRecovery(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 5}

	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{}
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 30 * time.Minute}

	// Tick 1: enter RED → row persisted (danger pct = 65/100 = 0.65).
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 65}
	monitorOne(context.Background(), d, *pos, mu, cache, st, th)
	if _, ok := ms.tierStates[pos.ID]; !ok {
		t.Fatalf("RED row not persisted after tick 1")
	}

	// Tick 2: danger pct drops to GREEN (10/100 = 0.10) → row deleted.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 10}
	pos2, _ := ms.GetPosition(context.Background(), pos.ID)
	monitorOne(context.Background(), d, *pos2, mu, cache, st, th)
	if st.tier != TierGreen {
		t.Errorf("tier=%s want GREEN after recovery", st.tier)
	}
	if _, ok := ms.tierStates[pos.ID]; ok {
		t.Errorf("tier row should be deleted after returning to GREEN")
	}
}

// =============================================================================
// Funding-payment dedup defense (in-memory cache + UNIQUE behaviour)
// =============================================================================

func TestMonitor_DuplicateFundingPaymentSkipped(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	pos := holdingPos(t, ms)

	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 10}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000, EquityUSD: 100, MaintenanceMargin: 10}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	// Pre-seed the table with a payment at ts=t1 so the in-memory cache will
	// be empty on first observation but the DB already has the row.
	t1 := time.Now().Add(-time.Hour)
	if _, _, err := ms.InsertFundingPayment(context.Background(), FundingPaymentRow{
		PositionID: pos.ID, Exchange: "bitmex", Ts: t1, Rate: 0.0003,
		PositionSize: 0.5, AmountUSD: 0.30,
	}); err != nil {
		t.Fatalf("seed payment: %v", err)
	}
	beforeTotal := ms.positions[pos.ID].TotalFundingReceivedUSD

	// Same ts comes back from the exchange — must NOT increment total or
	// insert a second row.
	bm.lastPay = &FundingPayment{Ts: t1, Rate: 0.0003}

	st := &marginState{tier: TierGreen}
	mu := &sync.Mutex{}
	cache := map[string]time.Time{} // empty — pretend monitor just restarted
	th := marginThresholds{Yellow: 0.30, Orange: 0.45, Red: 0.60, HardStop: 0.75, RedRecover: 0.50, RedCountdown: 30 * time.Minute}
	monitorOne(context.Background(), d, *pos, mu, cache, st, th)

	if got := len(ms.payments); got != 1 {
		t.Errorf("payments count=%d want 1 (no duplicate)", got)
	}
	if got := ms.positions[pos.ID].TotalFundingReceivedUSD; got != beforeTotal {
		t.Errorf("total_funding=%f want unchanged %f", got, beforeTotal)
	}
}

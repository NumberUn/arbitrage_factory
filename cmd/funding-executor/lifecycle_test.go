package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Tests for openPosition / closePosition / safety net.
//
// The mockExchange implements Exchange. The mockStore implements storeIface.
// Telegram is left nil → all alerts become log-only no-ops.
// =============================================================================

// newTestDeps wires up a fresh deps with a mock store and two mock exchanges.
func newTestDeps(t *testing.T) (*deps, *mockStore, *mockExchange, *mockExchange) {
	t.Helper()
	ms := newMockStore()
	dy := &mockExchange{name: "dydx"}
	bm := &mockExchange{name: "bitmex"}
	d := &deps{
		store:    ms,
		dydx:     dy,
		bitmex:   bm,
		telegram: nil,
		log:      zap.NewNop(),
	}
	return d, ms, dy, bm
}

// preflightOK installs typical pre-flight responses on both exchanges so open
// reaches the order-placement step. Long rate negative + short rate positive
// produces a positive spread APR.
func preflightOK(dy, bm *mockExchange) {
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1} // long pays nothing (negative=we receive)
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8} // short receives
}

func TestOpen_BothLegsFilled(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	preflightOK(dy, bm)
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "L", FilledSize: 0.5, FilledPrice: 2001, Status: "filled", FeeUSD: 1.0}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "S", FilledSize: 0.5, FilledPrice: 1999, Status: "filled", FeeUSD: 1.5}}}

	id, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000, 1)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if id == 0 {
		t.Fatalf("expected nonzero id")
	}
	pos := ms.positions[id]
	if pos.Status != "holding" {
		t.Errorf("status=%q want holding", pos.Status)
	}
	if pos.LegLongSize == 0 || pos.LegShortSize == 0 {
		t.Errorf("leg sizes not persisted: %+v", pos)
	}
	if pos.TotalEntryFeesUSD != 2.5 {
		t.Errorf("entry fees: got %f want 2.5", pos.TotalEntryFeesUSD)
	}
	if got := len(dy.calls()); got != 1 {
		t.Errorf("dydx PlaceMarketOrder calls=%d want 1", got)
	}
	if got := len(bm.calls()); got != 1 {
		t.Errorf("bitmex PlaceMarketOrder calls=%d want 1", got)
	}
}

func TestOpen_BothLegsFailed(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	preflightOK(dy, bm)
	dy.placeResps = []orderResp{{err: errors.New("dydx 503")}}
	bm.placeResps = []orderResp{{err: errors.New("bitmex 503")}}

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000, 1)
	if err == nil {
		t.Fatalf("expected error")
	}
	// Locate the failed row.
	var p *ArbPosition
	for _, x := range ms.positions {
		p = x
	}
	if p == nil || p.Status != "failed" {
		t.Fatalf("expected status=failed, got %+v", p)
	}
	if p.CloseReason != "both_legs_failed_open" {
		t.Errorf("reason=%q want both_legs_failed_open", p.CloseReason)
	}
}

func TestOpen_AsymmetricFill_LongFilledShortFailed(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	preflightOK(dy, bm)
	// long fills, short errors → safety net flattens long.
	dy.placeResps = []orderResp{
		{res: &OrderResult{OrderID: "L", FilledSize: 0.5, FilledPrice: 2001, Status: "filled"}},
		// safety net retries opposing SELL on dydx
		{res: &OrderResult{OrderID: "F", FilledSize: 0.5, FilledPrice: 2002, Status: "filled"}},
	}
	bm.placeResps = []orderResp{{err: errors.New("bitmex rejected")}}

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000, 1)
	if err == nil {
		t.Fatalf("expected asymmetric error")
	}
	var p *ArbPosition
	for _, x := range ms.positions {
		p = x
	}
	if p == nil {
		t.Fatalf("no position recorded")
	}
	if p.Status != "failed" {
		t.Errorf("status=%q want failed", p.Status)
	}
	if p.CloseReason != "naked_open_flattened" {
		t.Errorf("reason=%q want naked_open_flattened", p.CloseReason)
	}
	calls := dy.calls()
	if len(calls) != 2 {
		t.Errorf("dydx calls=%d want 2 (open + flatten)", len(calls))
	}
	if !calls[1].ReduceOnly {
		t.Errorf("flatten call must be ReduceOnly=true")
	}
	if calls[1].Side != SideSell {
		t.Errorf("flatten side=%v want SELL", calls[1].Side)
	}
}

func TestOpen_AsymmetricFill_FlattenAlsoFails(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	preflightOK(dy, bm)
	dy.placeResps = []orderResp{
		{res: &OrderResult{OrderID: "L", FilledSize: 0.5, FilledPrice: 2001, Status: "filled"}},
		// both flatten attempts fail
		{err: errors.New("503")},
		{err: errors.New("503")},
	}
	bm.placeResps = []orderResp{{err: errors.New("bitmex rejected")}}

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000, 1)
	if err == nil {
		t.Fatalf("expected error")
	}
	var p *ArbPosition
	for _, x := range ms.positions {
		p = x
	}
	if p == nil {
		t.Fatalf("no position recorded")
	}
	if p.CloseReason != "naked_open_unable_to_flatten" {
		t.Errorf("reason=%q want naked_open_unable_to_flatten", p.CloseReason)
	}
	if got := len(dy.calls()); got != 3 {
		t.Errorf("dydx calls=%d want 3 (open + 2 flatten retries)", got)
	}
}

func TestOpen_SpreadAprNegative(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.position = &PositionInfo{MarkPrice: 2000}
	bm.position = &PositionInfo{MarkPrice: 2000}
	// Long rate strongly positive, short small → spread is negative (long pays a lot).
	dy.funding = &FundingInfo{Rate: 0.001, IntervalHours: 1}
	bm.funding = &FundingInfo{Rate: 0.0001, IntervalHours: 8}

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000, 1)
	if err == nil {
		t.Fatalf("expected error for negative spread APR")
	}
	if len(dy.calls()) != 0 || len(bm.calls()) != 0 {
		t.Errorf("no orders should be placed when spread <= 0")
	}
}

func TestClose_BothLegsFilled(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	// Seed a holding position.
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 1000,
	})
	_ = ms.MarkHolding(context.Background(), id, 0.5, 0.5, 2000, 2000, 2.0)
	pos, _ := ms.GetPosition(context.Background(), id)
	pos.TotalFundingReceivedUSD = 5.0 // pretend we collected $5

	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "LX", FilledSize: 0.5, FilledPrice: 2010, Status: "filled", FeeUSD: 1.0}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "SX", FilledSize: 0.5, FilledPrice: 1990, Status: "filled", FeeUSD: 1.5}}}

	if err := closePosition(context.Background(), d, pos, "manual"); err != nil {
		t.Fatalf("close: %v", err)
	}
	cur := ms.positions[id]
	if cur.Status != "closed" {
		t.Errorf("status=%q want closed", cur.Status)
	}
	if cur.CloseReason != "manual" {
		t.Errorf("reason=%q want manual", cur.CloseReason)
	}
	// realized = funding - entryFees - exitFees = 5 - 2 - 2.5 = 0.5
	if cur.RealizedPnLUSD < 0.49 || cur.RealizedPnLUSD > 0.51 {
		t.Errorf("realized=%f want ~0.5", cur.RealizedPnLUSD)
	}
}

func TestClose_AsymmetricFill(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 1000,
	})
	_ = ms.MarkHolding(context.Background(), id, 0.5, 0.5, 2000, 2000, 2.0)
	pos, _ := ms.GetPosition(context.Background(), id)

	// dydx close fails; bitmex close succeeds.
	// Then safety net retries dydx (close mode) → succeeds.
	dy.placeResps = []orderResp{
		{err: errors.New("dydx 503")},                                                  // primary close on dydx
		{res: &OrderResult{OrderID: "FX", FilledSize: 0.5, FilledPrice: 2010, Status: "filled"}}, // safety-net flatten
	}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "SX", FilledSize: 0.5, FilledPrice: 1990, Status: "filled"}}}

	err := closePosition(context.Background(), d, pos, "manual")
	if err == nil {
		t.Fatalf("expected asymmetric error")
	}
	cur := ms.positions[id]
	if cur.Status != "failed" {
		t.Errorf("status=%q want failed", cur.Status)
	}
	if cur.CloseReason != "naked_close_flattened" {
		t.Errorf("reason=%q want naked_close_flattened", cur.CloseReason)
	}
	if got := len(dy.calls()); got != 2 {
		t.Errorf("dydx calls=%d want 2 (primary + flatten)", got)
	}
}

// =============================================================================
// T-091: 3-leg combo + leverage + partial close tests.
// =============================================================================

// preflight3Leg installs typical pre-flight responses for Scenario B (3-leg).
func preflight3Leg(dy, bm *mockExchange) {
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.positions = map[string]*PositionInfo{
		"ETHUSD":  {Symbol: "ETHUSD", MarkPrice: 2000},
		"XBTUSDT": {Symbol: "XBTUSDT", MarkPrice: 75000},
	}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}
}

func TestOpen_3Leg_AllFilled(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	preflight3Leg(dy, bm)
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "L", FilledSize: 0.125, FilledPrice: 2001, Status: "filled", FeeUSD: 0.5}}}
	// Use symbol-keyed responses to avoid concurrent-call race in mock FIFO.
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD":  {{res: &OrderResult{OrderID: "S", FilledSize: 0.125, FilledPrice: 1999, Status: "filled", FeeUSD: 0.5}}},
		"XBTUSDT": {{res: &OrderResult{OrderID: "H", FilledSize: 0.0033, FilledPrice: 75000, Status: "filled", FeeUSD: 0.3}}},
	}

	id, err := openPosition(context.Background(), d, "dydx-bitmex-eth-b", 50, 5)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	pos := ms.positions[id]
	if pos.Status != "holding" {
		t.Errorf("status=%q want holding", pos.Status)
	}
	if pos.Leverage != 5 {
		t.Errorf("leverage=%d want 5", pos.Leverage)
	}
	if pos.LegHedgeSize <= 0 {
		t.Errorf("hedge size not persisted: %f", pos.LegHedgeSize)
	}
	// SetLeverage called on dydx (1×) and bitmex (3×).
	if got := len(dy.setLeverageCalls); got != 1 {
		t.Errorf("dydx SetLeverage calls=%d want 1", got)
	}
	if got := len(bm.setLeverageCalls); got != 2 {
		t.Errorf("bitmex SetLeverage calls=%d want 2 (short + hedge)", got)
	}
}

func TestOpen_3Leg_HedgeFails(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	preflight3Leg(dy, bm)
	// dydx long + bitmex short fill, hedge errors → safety net flattens 2 legs.
	dy.placeResps = []orderResp{
		{res: &OrderResult{OrderID: "L", FilledSize: 0.125, FilledPrice: 2001, Status: "filled"}},
		// safety net flatten on dydx
		{res: &OrderResult{OrderID: "F1", FilledSize: 0.125, FilledPrice: 2002, Status: "filled"}},
	}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD": {
			{res: &OrderResult{OrderID: "S", FilledSize: 0.125, FilledPrice: 1999, Status: "filled"}},
			// safety net flatten on bitmex short
			{res: &OrderResult{OrderID: "F2", FilledSize: 0.125, FilledPrice: 2000, Status: "filled"}},
		},
		"XBTUSDT": {
			{err: errors.New("bitmex hedge rejected")},
		},
	}

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth-b", 50, 5)
	if err == nil {
		t.Fatalf("expected asymmetric error")
	}
	var pos *ArbPosition
	for _, x := range ms.positions {
		pos = x
	}
	if pos == nil || pos.Status != "failed" {
		t.Fatalf("expected status=failed, got %+v", pos)
	}
	if pos.CloseReason != "naked_open_flattened" {
		t.Errorf("reason=%q want naked_open_flattened", pos.CloseReason)
	}
}

func TestPartialClose_3Leg_HappyPath(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth-b", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 50, Leverage: 5,
		LegHedgeExchange: "bitmex", LegHedgeSymbol: "XBTUSDT",
	})
	_ = ms.MarkHolding(context.Background(), id, 0.125, 0.125, 2000, 2000, 1.0)
	_ = ms.MarkHoldingHedge(context.Background(), id, 0.0033, 75000)
	pos, _ := ms.GetPosition(context.Background(), id)

	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "PL", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}}}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD":  {{res: &OrderResult{OrderID: "PS", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}}},
		"XBTUSDT": {{res: &OrderResult{OrderID: "PH", FilledSize: 0.00165, FilledPrice: 75000, Status: "filled", FeeUSD: 0.1}}},
	}

	if err := partialClosePosition(context.Background(), d, pos, 0.50, "test"); err != nil {
		t.Fatalf("partialClose: %v", err)
	}
	cur := ms.positions[id]
	if cur.PartialCloseCount != 1 {
		t.Errorf("partial_close_count=%d want 1", cur.PartialCloseCount)
	}
	if cur.LegLongSize > 0.0626 || cur.LegLongSize < 0.0624 {
		t.Errorf("long size=%f want ~0.0625", cur.LegLongSize)
	}
	if cur.LegHedgeSize > 0.00166 || cur.LegHedgeSize < 0.00164 {
		t.Errorf("hedge size=%f want ~0.00165", cur.LegHedgeSize)
	}
}

// T-102: On asymmetric fill, ONLY the failed leg is re-issued. Already-filled
// legs MUST NOT be re-ordered (would over-close the position).
func TestPartialClose_RetryOnAsymmetricFill(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth-b", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 50, Leverage: 5,
		LegHedgeExchange: "bitmex", LegHedgeSymbol: "XBTUSDT",
	})
	_ = ms.MarkHolding(context.Background(), id, 0.125, 0.125, 2000, 2000, 1.0)
	_ = ms.MarkHoldingHedge(context.Background(), id, 0.0033, 75000)
	pos, _ := ms.GetPosition(context.Background(), id)

	// First batch: long fails, short OK (hits target), hedge OK (hits target).
	// Retry: ONLY long is re-issued — short + hedge MUST NOT be re-ordered.
	dy.placeResps = []orderResp{
		{err: errors.New("dydx 503")},
		{res: &OrderResult{OrderID: "PL2", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}},
	}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD": {
			{res: &OrderResult{OrderID: "PS", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}},
		},
		"XBTUSDT": {
			{res: &OrderResult{OrderID: "PH", FilledSize: 0.00165, FilledPrice: 75000, Status: "filled", FeeUSD: 0.1}},
		},
	}

	if err := partialClosePosition(context.Background(), d, pos, 0.50, "test"); err != nil {
		t.Fatalf("partialClose: %v", err)
	}
	cur := ms.positions[id]
	if cur.PartialCloseCount != 1 {
		t.Errorf("partial_close_count=%d want 1 (retry should have succeeded)", cur.PartialCloseCount)
	}

	// Long: 2 PlaceMarketOrder calls (initial fail + 1 retry).
	if got := len(dy.calls()); got != 2 {
		t.Errorf("dydx (long) PlaceMarketOrder calls=%d want 2 (1 fail + 1 retry)", got)
	}
	// BitMEX: short and hedge each called exactly once (not retried).
	bmCalls := bm.calls()
	var shortCalls, hedgeCalls int
	for _, c := range bmCalls {
		switch c.Symbol {
		case "ETHUSD":
			shortCalls++
		case "XBTUSDT":
			hedgeCalls++
		}
	}
	if shortCalls != 1 {
		t.Errorf("bitmex (short ETHUSD) calls=%d want 1 (no retry — already filled)", shortCalls)
	}
	if hedgeCalls != 1 {
		t.Errorf("bitmex (hedge XBTUSDT) calls=%d want 1 (no retry — already filled)", hedgeCalls)
	}
}

// T-102: First attempt long+short both fail, hedge succeeds. Retry covers
// long+short only — hedge must not be re-ordered.
func TestPartialClose_AsymmetricThenSymmetric_NoOverClose(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth-b", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 50, Leverage: 5,
		LegHedgeExchange: "bitmex", LegHedgeSymbol: "XBTUSDT",
	})
	_ = ms.MarkHolding(context.Background(), id, 0.125, 0.125, 2000, 2000, 1.0)
	_ = ms.MarkHoldingHedge(context.Background(), id, 0.0033, 75000)
	pos, _ := ms.GetPosition(context.Background(), id)

	// Attempt 1: long=fail, short=fail, hedge=success (hits target).
	// Attempt 2: long=success, short=success. Hedge MUST NOT be re-issued.
	dy.placeResps = []orderResp{
		{err: errors.New("dydx 503")},
		{res: &OrderResult{OrderID: "PL2", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}},
	}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD": {
			{err: errors.New("bitmex 503")},
			{res: &OrderResult{OrderID: "PS2", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}},
		},
		"XBTUSDT": {
			{res: &OrderResult{OrderID: "PH", FilledSize: 0.00165, FilledPrice: 75000, Status: "filled", FeeUSD: 0.1}},
		},
	}

	if err := partialClosePosition(context.Background(), d, pos, 0.50, "test"); err != nil {
		t.Fatalf("partialClose: %v", err)
	}
	cur := ms.positions[id]
	if cur.PartialCloseCount != 1 {
		t.Errorf("partial_close_count=%d want 1", cur.PartialCloseCount)
	}

	// Long: 2 calls. Short: 2 calls. Hedge: 1 call only.
	if got := len(dy.calls()); got != 2 {
		t.Errorf("dydx (long) calls=%d want 2", got)
	}
	bmCalls := bm.calls()
	var shortCalls, hedgeCalls int
	for _, c := range bmCalls {
		switch c.Symbol {
		case "ETHUSD":
			shortCalls++
		case "XBTUSDT":
			hedgeCalls++
		}
	}
	if shortCalls != 2 {
		t.Errorf("bitmex (short) calls=%d want 2 (1 fail + 1 retry)", shortCalls)
	}
	if hedgeCalls != 1 {
		t.Errorf("bitmex (hedge) calls=%d want 1 (no retry — already filled)", hedgeCalls)
	}

	// DB sizes reflect cumulative fills: 0.125 - 0.0625 = 0.0625 etc.
	if cur.LegLongSize > 0.0626 || cur.LegLongSize < 0.0624 {
		t.Errorf("long size=%f want ~0.0625", cur.LegLongSize)
	}
	if cur.LegShortSize > 0.0626 || cur.LegShortSize < 0.0624 {
		t.Errorf("short size=%f want ~0.0625", cur.LegShortSize)
	}
	if cur.LegHedgeSize > 0.00166 || cur.LegHedgeSize < 0.00164 {
		t.Errorf("hedge size=%f want ~0.00165", cur.LegHedgeSize)
	}
}

// T-102: First attempt fills 60% of target (partial fill below target). Retry
// fills another 35% → cumulative 95% closed (= tolerance threshold). No third
// attempt; no fallback-to-full-close.
func TestPartialClose_AccumulatesFillsAcrossAttempts(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 50, Leverage: 5,
	})
	_ = ms.MarkHolding(context.Background(), id, 0.100, 0.100, 2000, 2000, 1.0)
	pos, _ := ms.GetPosition(context.Background(), id)

	// Target per leg = 0.100 * 0.50 = 0.050.
	// Attempt 1: long fills 0.030 (60% of target), short fills full 0.050.
	// Attempt 2 (long only): fills another 0.0175 → cumulative 0.0475 (=95%).
	dy.placeResps = []orderResp{
		{res: &OrderResult{OrderID: "PL1", FilledSize: 0.030, FilledPrice: 2000, Status: "partial", FeeUSD: 0.1}},
		{res: &OrderResult{OrderID: "PL2", FilledSize: 0.0175, FilledPrice: 2000, Status: "partial", FeeUSD: 0.05}},
	}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD": {
			{res: &OrderResult{OrderID: "PS1", FilledSize: 0.050, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}},
		},
	}

	if err := partialClosePosition(context.Background(), d, pos, 0.50, "test"); err != nil {
		t.Fatalf("partialClose: %v", err)
	}
	cur := ms.positions[id]
	if cur.Status == "closed" {
		t.Errorf("status=closed — should NOT have fallen back to full close (within tolerance)")
	}
	if cur.PartialCloseCount != 1 {
		t.Errorf("partial_close_count=%d want 1", cur.PartialCloseCount)
	}
	// No third attempt: long called exactly twice.
	if got := len(dy.calls()); got != 2 {
		t.Errorf("dydx (long) calls=%d want 2 (no third attempt)", got)
	}
	// Short called only once (filled on attempt 1).
	bmCalls := bm.calls()
	var shortCalls int
	for _, c := range bmCalls {
		if c.Symbol == "ETHUSD" {
			shortCalls++
		}
	}
	if shortCalls != 1 {
		t.Errorf("bitmex (short) calls=%d want 1", shortCalls)
	}
	// Cumulative fills: long=0.0475, short=0.050.
	// New long size = 0.100 - 0.0475 = 0.0525.
	if cur.LegLongSize > 0.0526 || cur.LegLongSize < 0.0524 {
		t.Errorf("long size=%f want ~0.0525 (cumulative fills)", cur.LegLongSize)
	}
	if cur.LegShortSize > 0.0501 || cur.LegShortSize < 0.0499 {
		t.Errorf("short size=%f want ~0.050", cur.LegShortSize)
	}
}

// T-102: Cumulative fills across both attempts < 95% of target → fallback to
// full close with reason `partial_close_fallback_to_full`.
func TestPartialClose_BelowToleranceFallsBackToFullClose(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 50, Leverage: 5,
	})
	_ = ms.MarkHolding(context.Background(), id, 0.100, 0.100, 2000, 2000, 1.0)
	pos, _ := ms.GetPosition(context.Background(), id)

	// Target per leg = 0.050. Long: 50% + 30% = 80% cumulative (< 95% tolerance).
	dy.placeResps = []orderResp{
		{res: &OrderResult{OrderID: "PL1", FilledSize: 0.025, FilledPrice: 2000, Status: "partial", FeeUSD: 0.1}},
		{res: &OrderResult{OrderID: "PL2", FilledSize: 0.015, FilledPrice: 2000, Status: "partial", FeeUSD: 0.05}},
		// Fallback full-close on dydx for the remaining position.
		{res: &OrderResult{OrderID: "FC1", FilledSize: 0.060, FilledPrice: 2000, Status: "filled", FeeUSD: 0.3}},
	}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD": {
			{res: &OrderResult{OrderID: "PS1", FilledSize: 0.050, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}},
			// Fallback full-close on bitmex.
			{res: &OrderResult{OrderID: "FC2", FilledSize: 0.050, FilledPrice: 2000, Status: "filled", FeeUSD: 0.2}},
		},
	}

	if err := partialClosePosition(context.Background(), d, pos, 0.50, "test"); err != nil {
		t.Fatalf("expected fallback to succeed, got %v", err)
	}
	cur := ms.positions[id]
	if cur.Status != "closed" {
		t.Errorf("status=%q want closed (fallback to full close)", cur.Status)
	}
	if cur.CloseReason != "partial_close_fallback_to_full" {
		t.Errorf("close_reason=%q want partial_close_fallback_to_full", cur.CloseReason)
	}
}

func TestPartialClose_FallbackToFullClose(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: "dydx-bitmex-eth-b", ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 50, Leverage: 5,
		LegHedgeExchange: "bitmex", LegHedgeSymbol: "XBTUSDT",
	})
	_ = ms.MarkHolding(context.Background(), id, 0.125, 0.125, 2000, 2000, 1.0)
	_ = ms.MarkHoldingHedge(context.Background(), id, 0.0033, 75000)
	pos, _ := ms.GetPosition(context.Background(), id)

	// Both batch attempts fail on dydx. Short + hedge fill on attempt 1 (not
	// retried under T-102). Then fallback full close is triggered.
	dy.placeResps = []orderResp{
		{err: errors.New("dydx 503")},
		{err: errors.New("dydx 503")},
		// fallback closePosition full close on dydx
		{res: &OrderResult{OrderID: "FC1", FilledSize: 0.125, FilledPrice: 2000, Status: "filled"}},
	}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD": {
			{res: &OrderResult{OrderID: "PS", FilledSize: 0.0625, FilledPrice: 2000, Status: "filled"}},
			{res: &OrderResult{OrderID: "FC2", FilledSize: 0.125, FilledPrice: 2000, Status: "filled"}},
		},
		"XBTUSDT": {
			{res: &OrderResult{OrderID: "PH", FilledSize: 0.00165, FilledPrice: 75000, Status: "filled"}},
			{res: &OrderResult{OrderID: "FC3", FilledSize: 0.0033, FilledPrice: 75000, Status: "filled"}},
		},
	}

	err := partialClosePosition(context.Background(), d, pos, 0.50, "test")
	if err != nil {
		t.Fatalf("expected fallback to succeed, got %v", err)
	}
	cur := ms.positions[id]
	if cur.Status != "closed" {
		t.Errorf("status=%q want closed (fallback to full close)", cur.Status)
	}
}

func TestLeverageValidation(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	preflightOK(dy, bm)
	if _, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000, 0); err == nil {
		t.Errorf("leverage=0 should error")
	}
	if _, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000, 7); err == nil {
		t.Errorf("leverage=7 should error")
	}
}

func TestLeverageSizing(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	preflightOK(dy, bm)
	// At leverage=5, $50 capital × 5 = $250 notional per leg → 0.125 ETH at $2000 mark.
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "L", FilledSize: 0.125, FilledPrice: 2000, Status: "filled", FeeUSD: 0.5}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "S", FilledSize: 0.125, FilledPrice: 2000, Status: "filled", FeeUSD: 0.5}}}

	id, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 50, 5)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	cur := ms.positions[id]
	// LegLongSize should be 0.125 (notional 250 / mark 2000).
	if cur.LegLongSize > 0.126 || cur.LegLongSize < 0.124 {
		t.Errorf("long size=%f want ~0.125", cur.LegLongSize)
	}
}

// TestOpen_ScenarioE_LegSizes_E2E (T-098) is the regression guard for the
// BitMEX-sizing audit. It opens a Scenario E (3-leg) position at notional=$300,
// leverage=1 and asserts that each leg of the open is sized correctly in BASE
// units before being handed to the exchange clients.
//
// The actual contract-count conversion (base → BitMEX orderQty) is tested at
// the wire level in TestPlaceMarketOrder_WireFormat_ScenarioE; this test
// guards the lifecycle layer's per-leg base-size math.
//
// Inputs:
//   notionalUSD = $300, leverage = 1 → notional_per_leg = $300
//   ETH mark = $2000, BTC mark = $80000.
//
// Expected base-unit sizes (per lifecycle.go: notionalPerLeg / mark):
//   long  (dYdX ETH-USD)  : 300 / 2000  = 0.15 ETH
//   short (BitMEX ETHUSD) : 300 / 2000  = 0.15 ETH (base units, before quanto conversion)
//   hedge (BitMEX XBTUSD) : 300 / 80000 = 0.00375 BTC
func TestOpen_ScenarioE_LegSizes_E2E(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	// Pre-flight: dydx ETH-USD long at $2000; BitMEX ETHUSD short at $2000;
	// BitMEX XBTUSD hedge at $80000.
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.positions = map[string]*PositionInfo{
		"ETHUSD": {Symbol: "ETHUSD", MarkPrice: 2000},
		"XBTUSD": {Symbol: "XBTUSD", MarkPrice: 80000},
	}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}

	// Mock fills — the exchange clients return what they're told. We assert on
	// the captured MarketOrder.Size below.
	dy.placeResps = []orderResp{
		{res: &OrderResult{OrderID: "L", FilledSize: 0.15, FilledPrice: 2000, Status: "filled", FeeUSD: 0.3}},
	}
	bm.placeRespsBySymbol = map[string][]orderResp{
		"ETHUSD": {{res: &OrderResult{OrderID: "S", FilledSize: 0.15, FilledPrice: 2000, Status: "filled", FeeUSD: 0.3}}},
		"XBTUSD": {{res: &OrderResult{OrderID: "H", FilledSize: 0.00375, FilledPrice: 80000, Status: "filled", FeeUSD: 0.3}}},
	}

	id, err := openPosition(context.Background(), d, "dydx-bitmex-eth-e", 300, 1)
	if err != nil {
		t.Fatalf("open Scenario E: %v", err)
	}

	// Assert captured MarketOrder.Size on each leg.
	var dyLong, bmShort, bmHedge MarketOrder
	for _, c := range dy.calls() {
		if c.Symbol == "ETH-USD" && c.Side == SideBuy {
			dyLong = c
		}
	}
	for _, c := range bm.calls() {
		switch c.Symbol {
		case "ETHUSD":
			bmShort = c
		case "XBTUSD":
			bmHedge = c
		}
	}

	const eps = 1e-9
	want := func(name string, got, expected float64) {
		t.Helper()
		if got < expected-eps || got > expected+eps {
			t.Errorf("%s size=%v want %v", name, got, expected)
		}
	}
	want("long(dYdX ETH-USD)", dyLong.Size, 0.15)
	want("short(BitMEX ETHUSD)", bmShort.Size, 0.15)
	want("hedge(BitMEX XBTUSD)", bmHedge.Size, 0.00375)

	// USD-equivalent notional check: each leg must be $300.
	wantUSD := func(name string, sizeBase, mark, expected float64) {
		t.Helper()
		got := sizeBase * mark
		if got < expected-0.01 || got > expected+0.01 {
			t.Errorf("%s USD-equivalent=$%.2f want $%.2f", name, got, expected)
		}
	}
	wantUSD("long", dyLong.Size, 2000, 300)
	wantUSD("short", bmShort.Size, 2000, 300)
	wantUSD("hedge", bmHedge.Size, 80000, 300)

	// Sanity on the persisted position row.
	cur := ms.positions[id]
	if cur.Status != "holding" {
		t.Errorf("status=%q want holding", cur.Status)
	}
	if cur.LegHedgeSize < 0.00374 || cur.LegHedgeSize > 0.00376 {
		t.Errorf("LegHedgeSize=%v want ~0.00375", cur.LegHedgeSize)
	}
}

// preserve the time package usage so go-fmt doesn't strip the import in any
// future edit when only constants from the package would otherwise remain.
var _ = time.Second

// =============================================================================
// T-097 / T-099: computeAutoNotional tests.
//
// T-099 added a snap step at the end of computeAutoNotional that rounds the
// raw notional to the nearest integer multiple of 1 ETHUSD QUANTO contract's
// USD value. Tests use overrideContractUSD (a t.Cleanup-registered helper) to
// inject a deterministic per-contract USD value and stubETHUSDPosition to set
// the bitmex GetPosition("ETHUSD") response (its MarkPrice supplies the eth
// index price computeAutoNotional reads before calling the snap helper).
// =============================================================================

// overrideContractUSD swaps in a stub ethusdContractUSDValue that returns
// `value` regardless of inputs and restores the original on test cleanup.
func overrideContractUSD(t *testing.T, value float64) {
	t.Helper()
	prev := ethusdContractUSDValue
	ethusdContractUSDValue = func(_ context.Context, _ *deps, _ float64) (float64, error) {
		return value, nil
	}
	t.Cleanup(func() { ethusdContractUSDValue = prev })
}

// stubETHUSDPosition installs a non-zero ETHUSD mark on `bm` AND overrides the
// fetchBitmexMarkPrice hook so the mock-driven test path returns 2000 instead
// of attempting a real *BitMEXClient type assertion (T-092 hookable mark fetch).
// Restoration of the original fetchBitmexMarkPrice is registered via t.Cleanup.
func stubETHUSDPosition(t *testing.T, bm *mockExchange) {
	t.Helper()
	if bm.positions == nil {
		bm.positions = map[string]*PositionInfo{}
	}
	bm.positions["ETHUSD"] = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000}

	prev := fetchBitmexMarkPrice
	fetchBitmexMarkPrice = func(_ context.Context, _ *deps, _ string) (float64, error) {
		return 2000, nil
	}
	t.Cleanup(func() { fetchBitmexMarkPrice = prev })
}

func TestComputeAutoNotional_HappyPath(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 60, TotalEquityUSD: 60, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 100, TotalEquityUSD: 100, Currency: "MIXED"}
	stubETHUSDPosition(t, bm)
	// contract_usd = $1 → snap is identity, raw notional preserved.
	overrideContractUSD(t, 1.0)

	got, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err != nil {
		t.Fatalf("computeAutoNotional: %v", err)
	}
	want := 60.0 * 0.7 * 5.0 // 210
	if got < want-0.001 || got > want+0.001 {
		t.Errorf("notional=%f want %f", got, want)
	}
}

func TestComputeAutoNotional_BitMEXBottleneck(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 200, TotalEquityUSD: 200, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 30, TotalEquityUSD: 30, Currency: "MIXED"}
	stubETHUSDPosition(t, bm)
	overrideContractUSD(t, 1.0)

	got, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err != nil {
		t.Fatalf("computeAutoNotional: %v", err)
	}
	want := 30.0 * 0.7 * 5.0 // 105
	if got < want-0.001 || got > want+0.001 {
		t.Errorf("notional=%f want %f", got, want)
	}
}

func TestComputeAutoNotional_InsufficientCapital(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 5, TotalEquityUSD: 5, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 100, TotalEquityUSD: 100, Currency: "MIXED"}
	// Errors before snap path; no need to stub helper or position.

	_, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err == nil {
		t.Fatalf("expected error for insufficient capital")
	}
	if !strings.Contains(err.Error(), "insufficient") {
		t.Errorf("error %q should contain 'insufficient'", err)
	}
}

func TestComputeAutoNotional_MaxNotionalCap(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 1_000_000, TotalEquityUSD: 1_000_000, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 1_000_000, TotalEquityUSD: 1_000_000, Currency: "MIXED"}
	stubETHUSDPosition(t, bm)
	overrideContractUSD(t, 1.0)

	got, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err != nil {
		t.Fatalf("computeAutoNotional: %v", err)
	}
	if got != 10000 {
		t.Errorf("notional=%f want capped at 10000", got)
	}
}

func TestComputeAutoNotional_BalanceFetchError(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.balanceErr = errors.New("dydx 503")
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 100, TotalEquityUSD: 100, Currency: "MIXED"}

	_, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err == nil {
		t.Fatalf("expected error when dydx balance fetch fails")
	}
}

// -----------------------------------------------------------------------------
// T-099 — snap to ETHUSD QUANTO contract increment.
// -----------------------------------------------------------------------------

// TestComputeAutoNotional_SnapsToContractIncrement — raw notional $210 with
// contract_usd $160 rounds DOWN to 1 contract = $160 (210/160 = 1.31 → round 1).
func TestComputeAutoNotional_SnapsToContractIncrement(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 60, TotalEquityUSD: 60, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 100, TotalEquityUSD: 100, Currency: "MIXED"}
	stubETHUSDPosition(t, bm)
	overrideContractUSD(t, 160.0)

	// raw = min(60,100)*0.7*5 = 210; round(210/160)=1 → snapped 160.
	got, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err != nil {
		t.Fatalf("computeAutoNotional: %v", err)
	}
	if got < 159.99 || got > 160.01 {
		t.Errorf("snapped notional=%f want 160 (1 ETHUSD contract)", got)
	}
}

// TestComputeAutoNotional_SnapsToHigherIncrement — raw $260 rounds UP to
// 2 contracts ($320) since round(260/160)=round(1.625)=2.
func TestComputeAutoNotional_SnapsToHigherIncrement(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	// Pick balances that produce raw $260: min(74.286, 200)*0.7*5 = 260.
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 74.286, TotalEquityUSD: 74.286, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 200, TotalEquityUSD: 200, Currency: "MIXED"}
	stubETHUSDPosition(t, bm)
	overrideContractUSD(t, 160.0)

	got, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err != nil {
		t.Fatalf("computeAutoNotional: %v", err)
	}
	if got < 319.99 || got > 320.01 {
		t.Errorf("snapped notional=%f want 320 (2 ETHUSD contracts)", got)
	}
}

// TestComputeAutoNotional_BelowMinAfterSnap — capital tiny, raw rounds to 0
// contracts → snapped $0 < minNotional → error.
func TestComputeAutoNotional_BelowMinAfterSnap(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	// raw = min(20,100)*0.7*5 = 70; round(70/160)=0 → snapped 0.
	// minNotional=20 must still be passable from raw to reach the snap step.
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 20, TotalEquityUSD: 20, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 100, TotalEquityUSD: 100, Currency: "MIXED"}
	stubETHUSDPosition(t, bm)
	overrideContractUSD(t, 160.0)

	_, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err == nil {
		t.Fatalf("expected error when snapped notional rounds to 0 contracts")
	}
	if !strings.Contains(err.Error(), "below min") {
		t.Errorf("error %q should mention 'below min'", err)
	}
}

// TestComputeAutoNotional_CapsAndSnaps — raw is huge, hits maxNotional cap,
// then re-floors to fit: floor(10000/160)*160 = 62*160 = 9920.
func TestComputeAutoNotional_CapsAndSnaps(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 1_000_000, TotalEquityUSD: 1_000_000, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 1_000_000, TotalEquityUSD: 1_000_000, Currency: "MIXED"}
	stubETHUSDPosition(t, bm)
	overrideContractUSD(t, 160.0)

	got, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err != nil {
		t.Fatalf("computeAutoNotional: %v", err)
	}
	if got < 9919.99 || got > 9920.01 {
		t.Errorf("snapped+capped notional=%f want 9920 (62 ETHUSD contracts)", got)
	}
}

// TestComputeAutoNotional_ContractValueFetchError — helper returns error →
// computeAutoNotional propagates it.
func TestComputeAutoNotional_ContractValueFetchError(t *testing.T) {
	d, _, dy, bm := newTestDeps(t)
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 60, TotalEquityUSD: 60, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 100, TotalEquityUSD: 100, Currency: "MIXED"}
	stubETHUSDPosition(t, bm)

	prev := ethusdContractUSDValue
	ethusdContractUSDValue = func(_ context.Context, _ *deps, _ float64) (float64, error) {
		return 0, errors.New("bitmex 503: instrument fetch failed")
	}
	t.Cleanup(func() { ethusdContractUSDValue = prev })

	_, err := computeAutoNotional(context.Background(), d, 5, 0.7, 20, 10000)
	if err == nil {
		t.Fatalf("expected propagated error from helper")
	}
	if !strings.Contains(err.Error(), "ethusd contract value") {
		t.Errorf("error %q should mention 'ethusd contract value'", err)
	}
}

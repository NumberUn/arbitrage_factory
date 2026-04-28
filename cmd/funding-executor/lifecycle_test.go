package main

import (
	"context"
	"errors"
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

	id, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000)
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

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000)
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

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000)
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

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000)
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

	_, err := openPosition(context.Background(), d, "dydx-bitmex-eth", 1000)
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

// preserve the time package usage so go-fmt doesn't strip the import in any
// future edit when only constants from the package would otherwise remain.
var _ = time.Second

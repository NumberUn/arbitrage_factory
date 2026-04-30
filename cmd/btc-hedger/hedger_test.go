package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Unit tests for the btc-hedger state machine.
//
// We don't hit the live API. fakeBitmex is a hand-rolled fake that returns
// canned wallet + position values and records placed orders. Pattern matches
// cmd/funding-executor/mock_exchange_test.go.
// =============================================================================

type fakeBitmex struct {
	wallet     *WalletBalance
	walletErr  error
	position   *PositionInfo
	positionErr error
	orderErr   error

	placed []MarketOrder
}

func (f *fakeBitmex) GetWalletBalance(_ context.Context) (*WalletBalance, error) {
	return f.wallet, f.walletErr
}
func (f *fakeBitmex) GetXBTUSDPosition(_ context.Context) (*PositionInfo, error) {
	return f.position, f.positionErr
}
func (f *fakeBitmex) PlaceMarketOrder(_ context.Context, o MarketOrder) (*OrderResult, error) {
	if f.orderErr != nil {
		return nil, f.orderErr
	}
	f.placed = append(f.placed, o)
	return &OrderResult{
		OrderID:     "fake-order",
		Symbol:      o.Symbol,
		Side:        o.Side,
		FilledQty:   o.ContractsUSD,
		FilledPrice: f.wallet.MarkPrice,
		Status:      "filled",
		FeeUSD:      o.ContractsUSD * 0.00075,
		Timestamp:   time.Now(),
	}, nil
}

func mkHedger(t *testing.T, cfg Config, fb *fakeBitmex) *Hedger {
	t.Helper()
	h := NewHedger(cfg, fb, nil, zap.NewNop())
	// Deterministic clock starts at unix=1_000_000.
	now := time.Unix(1_000_000, 0)
	h.now = func() time.Time { return now }
	return h
}

// 1. Wallet exceeds current short → opens additional short (lot-aligned).
func TestHedger_OpensAdditionalShort_WhenWalletExceedsCurrentHedge(t *testing.T) {
	// delta = $250 - $50 = $200 → exactly one lot ($200 rounded to $200)
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.003272, MarkPrice: 76400, USD: 250},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: -50, NotionalUSD: -50, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "open_short" {
		t.Fatalf("action=%q want open_short", r.Action)
	}
	if len(fb.placed) != 1 {
		t.Fatalf("expected 1 order placed, got %d", len(fb.placed))
	}
	o := fb.placed[0]
	if o.Side != SideSell {
		t.Errorf("side=%v want sell", o.Side)
	}
	if o.ReduceOnly {
		t.Errorf("reduceOnly=true; want false for new short")
	}
	if o.ContractsUSD != 200 {
		t.Errorf("contracts=%.2f want 200", o.ContractsUSD)
	}
}

// 2. Wallet shrinks below current short → reduce-only buy (lot-aligned).
func TestHedger_ReducesShort_WhenWalletShrinksBelowHedge(t *testing.T) {
	// delta = $80 - $200 = -$120 → rounded down to $100
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.001047, MarkPrice: 76400, USD: 80},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: -200, NotionalUSD: -200, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "reduce_short" {
		t.Fatalf("action=%q want reduce_short", r.Action)
	}
	if len(fb.placed) != 1 {
		t.Fatalf("expected 1 order, got %d", len(fb.placed))
	}
	o := fb.placed[0]
	if o.Side != SideBuy {
		t.Errorf("side=%v want buy", o.Side)
	}
	if !o.ReduceOnly {
		t.Errorf("reduceOnly=false; want true for shrink")
	}
	if o.ContractsUSD != 100 {
		t.Errorf("contracts=%.2f want 100", o.ContractsUSD)
	}
}

// 3. |delta| < threshold → no order placed.
func TestHedger_NoActionWithinThreshold(t *testing.T) {
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.00131, MarkPrice: 76400, USD: 100},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: -95, NotionalUSD: -95, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "skip_threshold" {
		t.Fatalf("action=%q want skip_threshold", r.Action)
	}
	if len(fb.placed) != 0 {
		t.Fatalf("expected 0 orders, got %d", len(fb.placed))
	}
}

// 4. Cooldown blocks rapid re-trade.
func TestHedger_CooldownBlocksRapidTrades(t *testing.T) {
	// delta = $250 - $50 = $200 → exactly one lot
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.003272, MarkPrice: 76400, USD: 250},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: -50, NotionalUSD: -50, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	// First tick succeeds.
	r1 := h.RunOnce(context.Background(), false)
	if r1.Action != "open_short" {
		t.Fatalf("first tick action=%q want open_short", r1.Action)
	}
	if len(fb.placed) != 1 {
		t.Fatalf("first tick: expected 1 order, got %d", len(fb.placed))
	}

	// Advance clock by 10s (still inside 30s cooldown).
	now := h.now().Add(10 * time.Second)
	h.now = func() time.Time { return now }

	// Position not updated (still -50) — still need a hedge but cooldown blocks.
	r2 := h.RunOnce(context.Background(), false)
	if r2.Action != "skip_cooldown" {
		t.Fatalf("second tick action=%q want skip_cooldown", r2.Action)
	}
	if len(fb.placed) != 1 {
		t.Fatalf("second tick should not have placed an order; placed=%d", len(fb.placed))
	}
}

// 5. Large delta — places full order (no per-tick cap any more).
// wallet=$350, no short → delta=$350, nearest lot = $300 (residual $50 vs $50;
// tie goes to floor, so $300). On the next tick, residual delta = $50 → skip.
func TestHedger_LargeDeltaPlacesFullOrder(t *testing.T) {
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.00458, MarkPrice: 76400, USD: 350},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: 0, NotionalUSD: 0, MarkPrice: 76400},
	}
	cfg := DefaultConfig()
	cfg.RunawayMultiplier = 0 // disable; current=0 means ratio undefined anyway
	h := mkHedger(t, cfg, fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "open_short" {
		t.Fatalf("action=%q want open_short", r.Action)
	}
	if len(fb.placed) != 1 {
		t.Fatalf("expected 1 order, got %d", len(fb.placed))
	}
	if fb.placed[0].ContractsUSD != 300 {
		t.Errorf("order contracts=%.0f want 300", fb.placed[0].ContractsUSD)
	}
}

// 6. Existing LONG position → CRITICAL skip, no order placed.
func TestHedger_RefusesOnLongPosition(t *testing.T) {
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.00131, MarkPrice: 76400, USD: 100},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: 50, NotionalUSD: 50, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "skip_long_position" {
		t.Fatalf("action=%q want skip_long_position", r.Action)
	}
	if len(fb.placed) != 0 {
		t.Fatalf("expected 0 orders, got %d", len(fb.placed))
	}
}

// 7. GetWalletBalance API error → skip, no order, no panic.
func TestHedger_SkipsOnAPIError(t *testing.T) {
	fb := &fakeBitmex{
		walletErr: errors.New("bitmex 503"),
		position:  &PositionInfo{Symbol: "XBTUSD", CurrentQty: -50, NotionalUSD: -50, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "skip_api_error" {
		t.Fatalf("action=%q want skip_api_error", r.Action)
	}
	if r.Err == nil {
		t.Errorf("expected Err on api failure")
	}
	if len(fb.placed) != 0 {
		t.Fatalf("expected 0 orders, got %d", len(fb.placed))
	}
}

// 8. Wallet < MinWalletUSD → skip.
func TestHedger_SkipsOnTinyWallet(t *testing.T) {
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.0000654, MarkPrice: 76400, USD: 5},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: 0, NotionalUSD: 0, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "skip_tiny_wallet" {
		t.Fatalf("action=%q want skip_tiny_wallet", r.Action)
	}
	if len(fb.placed) != 0 {
		t.Fatalf("expected 0 orders, got %d", len(fb.placed))
	}
}

// 9. Runaway delta (target/current > 5x) → CRITICAL skip.
func TestHedger_RefusesOnRunawayDelta(t *testing.T) {
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.0131, MarkPrice: 76400, USD: 1000},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: -50, NotionalUSD: -50, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "skip_runaway" {
		t.Fatalf("action=%q want skip_runaway", r.Action)
	}
	if len(fb.placed) != 0 {
		t.Fatalf("expected 0 orders, got %d", len(fb.placed))
	}
}

// 10. Dry-run computes action but never places an order.
func TestHedger_DryRunPlacesNoOrder(t *testing.T) {
	// delta = $200 - $50 = $150 → rounded to $100
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.002618, MarkPrice: 76400, USD: 200},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: -50, NotionalUSD: -50, MarkPrice: 76400},
	}
	h := mkHedger(t, DefaultConfig(), fb)

	r := h.RunOnce(context.Background(), true)

	if r.Action != "open_short" {
		t.Fatalf("action=%q want open_short", r.Action)
	}
	if len(fb.placed) != 0 {
		t.Fatalf("dry-run must not place orders; placed=%d", len(fb.placed))
	}
	if r.OrderUSD != 100 {
		t.Errorf("dry-run order_usd=%.2f want 100", r.OrderUSD)
	}
}

// 11a. Delta below half-lot ($50) → skip_lot_size, no order.
// Round-to-nearest: residual at floor ($40) < residual at ceil ($60), so floor wins → 0.
func TestHedger_SkipsBelowHalfLot(t *testing.T) {
	// wallet=$40, no existing short → delta=$40, nearest lot = $0
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.000416, MarkPrice: 96100, USD: 40.00},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: 0, NotionalUSD: 0, MarkPrice: 96100},
	}
	cfg := DefaultConfig()
	cfg.RunawayMultiplier = 0 // disable; current=0 means ratio undefined
	h := mkHedger(t, cfg, fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "skip_lot_size" {
		t.Fatalf("action=%q want skip_lot_size", r.Action)
	}
	if len(fb.placed) != 0 {
		t.Fatalf("expected 0 orders, got %d", len(fb.placed))
	}
}

// 11b. Delta above half-lot but below full lot ($91.42) → round UP to $100,
// open_short. Leaving $91.42 unhedged is worse than over-hedging by $8.58.
func TestHedger_RoundsUpAboveHalfLot(t *testing.T) {
	// wallet=$91.42, no existing short → delta=$91.42, nearest lot = $100
	fb := &fakeBitmex{
		wallet:   &WalletBalance{XBT: 0.000951, MarkPrice: 96100, USD: 91.42},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: 0, NotionalUSD: 0, MarkPrice: 96100},
	}
	cfg := DefaultConfig()
	cfg.RunawayMultiplier = 0 // disable; current=0 means ratio undefined
	h := mkHedger(t, cfg, fb)

	r := h.RunOnce(context.Background(), false)

	if r.Action != "open_short" {
		t.Fatalf("action=%q want open_short", r.Action)
	}
	if r.OrderUSD != 100 {
		t.Errorf("order_usd=%.2f want 100", r.OrderUSD)
	}
	if len(fb.placed) != 1 {
		t.Fatalf("expected 1 order, got %d", len(fb.placed))
	}
}

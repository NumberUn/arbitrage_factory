package main

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// =============================================================================
// Unit tests for the pre-flight validator (T-067).
//
// These tests do NOT hit any real exchange. They use a hand-rolled fake
// Exchange — same pattern as safety_net_test.go's fakeExchange (T-066) — but
// renamed to fakePreflightExchange so the two test files do not collide on
// the type name. Both fakes live in package main and are used only in tests.
//
// The method below also augments the existing safety-net fakeExchange (defined
// in safety_net_test.go) with a GetInstrumentMeta implementation so that fake
// continues to satisfy the now-extended Exchange interface. Splitting methods
// of a single struct across files in the same package is permitted in Go.
// =============================================================================

// GetInstrumentMeta on the safety-net test fake (defined in safety_net_test.go).
// Required because the Exchange interface now has GetInstrumentMeta.
func (f *fakeExchange) GetInstrumentMeta(_ context.Context, symbol string) (InstrumentMeta, error) {
	return InstrumentMeta{Symbol: symbol}, nil
}

// fakePreflightExchange records GetInstrumentMeta calls and serves a canned
// queue of (meta, err) pairs in order.
type fakePreflightExchange struct {
	name      string
	responses []metaResp
	calls     int32 // atomic
}

type metaResp struct {
	meta InstrumentMeta
	err  error
}

func (f *fakePreflightExchange) Name() string { return f.name }

func (f *fakePreflightExchange) GetInstrumentMeta(_ context.Context, symbol string) (InstrumentMeta, error) {
	idx := atomic.AddInt32(&f.calls, 1) - 1
	if int(idx) >= len(f.responses) {
		return InstrumentMeta{}, errors.New("fakePreflightExchange: no response queued")
	}
	r := f.responses[idx]
	if r.err == nil {
		r.meta.Symbol = symbol
	}
	return r.meta, r.err
}

// Stubs for the rest of the Exchange interface — none of these are touched
// by the preflight tests, but the methods must exist for interface satisfaction.
func (f *fakePreflightExchange) PlaceOrder(_ context.Context, _ OrderRequest) (*OrderResult, error) {
	return nil, errors.New("not used")
}
func (f *fakePreflightExchange) CancelOrder(_ context.Context, _ string) error  { return nil }
func (f *fakePreflightExchange) GetPositions(_ context.Context) ([]Position, error) { return nil, nil }
func (f *fakePreflightExchange) GetBalance(_ context.Context, _ string) (*Balance, error) {
	return nil, nil
}
func (f *fakePreflightExchange) SymbolFor(p string) string                          { return p }
func (f *fakePreflightExchange) FeesBps() float64                                   { return 0 }
func (f *fakePreflightExchange) MinBaseQty(_ string) float64                        { return 0 }
func (f *fakePreflightExchange) CloseAllPositions(_ context.Context) (int, error)   { return 0, nil }

// (a) Order below min notional → "notional_below_min".
func TestValidateOrder_NotionalBelowMin(t *testing.T) {
	meta := InstrumentMeta{Symbol: "ETHUSDT", MinNotionalUSD: 5, MinQty: 0.0001, LotStep: 0.0001, TickSize: 0.01}
	order := OrderRequest{Symbol: "ETHUSDT", Size: 0.001, Price: 2000} // notional = $2 < $5
	err := ValidateOrder(order, meta)
	if err == nil {
		t.Fatal("expected notional_below_min error, got nil")
	}
	if reasonCode(err) != "notional_below_min" {
		t.Errorf("expected reason notional_below_min, got %q (full err: %v)", reasonCode(err), err)
	}
}

// (b) Order qty not multiple of lot step → "qty_not_lot_step_multiple".
func TestValidateOrder_QtyNotLotStepMultiple(t *testing.T) {
	meta := InstrumentMeta{Symbol: "ETHUSDT", MinNotionalUSD: 0, MinQty: 0.0001, LotStep: 0.001, TickSize: 0}
	order := OrderRequest{Symbol: "ETHUSDT", Size: 0.0015, Price: 2000} // 0.0015 is not multiple of 0.001
	err := ValidateOrder(order, meta)
	if err == nil {
		t.Fatal("expected qty_not_lot_step_multiple error, got nil")
	}
	if reasonCode(err) != "qty_not_lot_step_multiple" {
		t.Errorf("expected reason qty_not_lot_step_multiple, got %q (full err: %v)", reasonCode(err), err)
	}

	// Sanity: 0.002 IS a multiple of 0.001 → must pass.
	order.Size = 0.002
	if err := ValidateOrder(order, meta); err != nil {
		t.Errorf("expected pass for size=0.002 step=0.001, got %v", err)
	}
}

// Other reasons exercised once for completeness.
func TestValidateOrder_OtherReasons(t *testing.T) {
	tests := []struct {
		name   string
		meta   InstrumentMeta
		order  OrderRequest
		reason string
	}{
		{
			name:   "qty_below_min",
			meta:   InstrumentMeta{MinQty: 0.01, LotStep: 0.01, TickSize: 0.01},
			order:  OrderRequest{Size: 0.005, Price: 100},
			reason: "qty_below_min",
		},
		{
			name:   "price_not_tick_multiple",
			meta:   InstrumentMeta{MinQty: 0, LotStep: 0.01, TickSize: 0.5},
			order:  OrderRequest{Size: 0.01, Price: 100.3},
			reason: "price_not_tick_multiple",
		},
		{
			name:   "qty_above_max",
			meta:   InstrumentMeta{MinQty: 0, LotStep: 0.01, TickSize: 0.01, MaxQty: 5},
			order:  OrderRequest{Size: 10, Price: 100},
			reason: "qty_above_max",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateOrder(tt.order, tt.meta)
			if err == nil {
				t.Fatalf("expected %s error, got nil", tt.reason)
			}
			if reasonCode(err) != tt.reason {
				t.Errorf("expected reason %q, got %q (full err: %v)", tt.reason, reasonCode(err), err)
			}
		})
	}
}

// (c) Cache hit avoids a second fetch.
func TestMetaCache_HitAvoidsSecondFetch(t *testing.T) {
	exch := &fakePreflightExchange{
		name: "toobit",
		responses: []metaResp{
			{meta: InstrumentMeta{MinQty: 0.001, LotStep: 0.001, TickSize: 0.1}},
		},
	}
	cache := newMetaCache(zap.NewNop())
	ctx := context.Background()
	if _, err := cache.get(ctx, "toobit", "ETHUSDT", exch.GetInstrumentMeta); err != nil {
		t.Fatalf("first get: %v", err)
	}
	if _, err := cache.get(ctx, "toobit", "ETHUSDT", exch.GetInstrumentMeta); err != nil {
		t.Fatalf("second get: %v", err)
	}
	if got := atomic.LoadInt32(&exch.calls); got != 1 {
		t.Errorf("expected exactly 1 fetch (second served from cache), got %d", got)
	}
}

// (d) Cache miss + API error with NO prior cache → conservative reject (error returned).
func TestMetaCache_ColdMissError_ConservativeReject(t *testing.T) {
	exch := &fakePreflightExchange{
		name: "toobit",
		responses: []metaResp{
			{err: errors.New("toobit 502")},
		},
	}
	cache := newMetaCache(zap.NewNop())
	_, err := cache.get(context.Background(), "toobit", "ETHUSDT", exch.GetInstrumentMeta)
	if err == nil {
		t.Fatal("expected error on cold-cache fetch failure, got nil")
	}
	if !strings.Contains(err.Error(), "cold-cache") {
		t.Errorf("expected error mentioning cold-cache, got %v", err)
	}
}

// (e) Cache miss + API error with prior cache → stale served + warning logged.
func TestMetaCache_StaleServedOnRefreshError(t *testing.T) {
	// Use observer logger to assert that the warning was emitted.
	core, recorded := observer.New(zap.WarnLevel)
	log := zap.New(core)

	exch := &fakePreflightExchange{
		name: "toobit",
		responses: []metaResp{
			{meta: InstrumentMeta{MinQty: 0.001, LotStep: 0.001, TickSize: 0.1}}, // initial OK
			{err: errors.New("toobit 502")},                                       // refresh fails
		},
	}
	cache := newMetaCache(log)
	ctx := context.Background()

	// Seed the cache with a fresh-but-already-expired entry. We simulate
	// expiration by directly poking the entry's expiresAt into the past.
	if _, err := cache.get(ctx, "toobit", "ETHUSDT", exch.GetInstrumentMeta); err != nil {
		t.Fatalf("seed: %v", err)
	}
	key := metaCacheKey("toobit", "ETHUSDT")
	v, _ := cache.m.Load(key)
	entry := v.(metaCacheEntry)
	// Force expiry.
	entry.expiresAt = entry.expiresAt.Add(-2 * metaCacheTTL)
	cache.m.Store(key, entry)

	// This call should detect stale → call fetch → fetch errors → serve stale.
	meta, err := cache.get(ctx, "toobit", "ETHUSDT", exch.GetInstrumentMeta)
	if err != nil {
		t.Fatalf("expected stale-served, got error: %v", err)
	}
	if meta.MinQty != 0.001 {
		t.Errorf("expected stale meta returned (MinQty=0.001), got %+v", meta)
	}

	// Warning must have been logged.
	found := false
	for _, e := range recorded.All() {
		if strings.Contains(e.Message, "instrument meta refresh failed") {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("expected warning 'instrument meta refresh failed' to be logged, got entries: %v", recorded.All())
	}
}

// End-to-end: preflightCheck rejects when leg B fails validation, persists row,
// increments counter. Uses a temp SQLite store.
func TestPreflightCheck_RejectsAndPersists(t *testing.T) {
	exchA := &fakePreflightExchange{
		name: "bitmex",
		responses: []metaResp{
			{meta: InstrumentMeta{MinQty: 0, LotStep: 0.0001, TickSize: 0.1, MinNotionalUSD: 1}},
		},
	}
	exchB := &fakePreflightExchange{
		name: "toobit",
		responses: []metaResp{
			// minNotional 100 USDT — our $40 order will fail.
			{meta: InstrumentMeta{MinQty: 0, LotStep: 0.001, TickSize: 0.01, MinNotionalUSD: 100}},
		},
	}
	s, store := newTestStrategy(t, map[string]Exchange{"bitmex": exchA, "toobit": exchB})

	sig := SpreadSignal{
		Pair: "ETH/$", BuyExch: "bitmex", SellExch: "toobit",
		BuySymbol: "ETHUSD", SellSymbol: "ETHUSDT",
		BuyPrice: 2000, SellPrice: 2000,
	}
	buyReq := OrderRequest{Symbol: "ETHUSD", Side: SideBuy, Type: OrderTypeMarket, Size: 0.02, Price: 2000}
	sellReq := OrderRequest{Symbol: "ETHUSDT", Side: SideSell, Type: OrderTypeMarket, Size: 0.02, Price: 2000}

	if s.preflightCheck(context.Background(), sig, buyReq, sellReq) {
		t.Fatal("expected preflightCheck to return false (leg B notional too small)")
	}

	// Counter incremented for "notional_below_min".
	stats := s.GetPreflightRejectStats()
	if stats["notional_below_min"] != 1 {
		t.Errorf("expected notional_below_min counter=1, got %v", stats)
	}

	// One row persisted with the right reason and exchange.
	row := store.db.QueryRow(`SELECT exchange, pair, reason FROM orders_rejected_preflight ORDER BY id DESC LIMIT 1`)
	var ex, pair, reason string
	if err := row.Scan(&ex, &pair, &reason); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			t.Fatal("expected one rejection row, found none")
		}
		t.Fatal(err)
	}
	if ex != "toobit" || pair != "ETH/$" || reason != "notional_below_min" {
		t.Errorf("row mismatch: ex=%q pair=%q reason=%q", ex, pair, reason)
	}
}

package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

// =============================================================================
// T-097: tryAutoOpen tests.
//
// All tests construct an AutoConfig in-memory (no env reads) and invoke
// tryAutoOpen directly so they run in milliseconds with no background ticker.
// =============================================================================

// defaultAutoCfg returns a typical, valid AutoConfig for tests.
func defaultAutoCfg() AutoConfig {
	return AutoConfig{
		DefaultLeverage:        5,
		CapitalBufferPct:       0.7,
		MinNotionalUSD:         20,
		MaxNotionalUSD:         10000,
		AutoOpenEnabled:        true,
		AutoOpenCombo:          comboDYDXBitMEXETH, // 2-leg keeps test setup small
		AutoOpenMinAPRPct:      20.0,
		AutoOpenCheckInterval:  5 * time.Minute,
		AutoOpenReopenCooldown: 4 * time.Hour,
	}
}

// installPreflightForOpen wires in the funding/position responses needed to let
// openPosition reach the place-order step (positive spread APR + non-zero marks).
func installPreflightForOpen(dy, bm *mockExchange) {
	dy.position = &PositionInfo{Symbol: "ETH-USD", MarkPrice: 2000}
	dy.funding = &FundingInfo{Rate: -0.0001, IntervalHours: 1}
	bm.position = &PositionInfo{Symbol: "ETHUSD", MarkPrice: 2000}
	bm.funding = &FundingInfo{Rate: 0.0003, IntervalHours: 8}
}

// TestAutoOpen_DisabledWhenFlagFalse — runAutoOpen with Enabled=false returns
// immediately without contacting store/exchange.
func TestAutoOpen_DisabledWhenFlagFalse(t *testing.T) {
	d, _, _, _ := newTestDeps(t)
	cfg := defaultAutoCfg()
	cfg.AutoOpenEnabled = false

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		runAutoOpen(ctx, d, cfg)
		close(done)
	}()

	select {
	case <-done:
		// expected: returned immediately
	case <-time.After(50 * time.Millisecond):
		t.Errorf("runAutoOpen with Enabled=false should return immediately")
	}
}

// TestAutoOpen_SkipsWhenActivePositionExists — when an open position already
// exists for the configured combo, no order is placed.
func TestAutoOpen_SkipsWhenActivePositionExists(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	cfg := defaultAutoCfg()

	// Seed an active holding position for the combo.
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: cfg.AutoOpenCombo, ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 100,
	})
	_ = ms.MarkHolding(context.Background(), id, 0.05, 0.05, 2000, 2000, 1.0)

	// Even if scout / spread is great, the active-position check must short-circuit.
	ms.setLiveFundingRow("dydx", "ETH", -0.001, 1, time.Now())
	ms.setLiveFundingRow("bitmex", "ETH", 0.001, 8, time.Now())

	tryAutoOpen(context.Background(), d, cfg)

	if got := len(dy.calls()); got != 0 {
		t.Errorf("dydx calls=%d want 0", got)
	}
	if got := len(bm.calls()); got != 0 {
		t.Errorf("bitmex calls=%d want 0", got)
	}
}

// TestAutoOpen_SkipsWhenInCooldown — last close was inside cooldown → no open.
func TestAutoOpen_SkipsWhenInCooldown(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	cfg := defaultAutoCfg()

	// Seed a closed position with closed_at = now (well within 4h cooldown).
	id, _ := ms.InsertOpeningPosition(context.Background(), ArbPosition{
		ComboName: cfg.AutoOpenCombo, ExchLong: "dydx", ExchShort: "bitmex",
		Symbol: "ETH", NotionalUSD: 100,
	})
	_ = ms.MarkHolding(context.Background(), id, 0.05, 0.05, 2000, 2000, 1.0)
	_ = ms.MarkClosed(context.Background(), id, 2000, 2000, 1.0, 0.5, "manual")

	// Scout shows favourable spread.
	ms.setLiveFundingRow("dydx", "ETH", -0.001, 1, time.Now())
	ms.setLiveFundingRow("bitmex", "ETH", 0.001, 8, time.Now())

	tryAutoOpen(context.Background(), d, cfg)

	if got := len(dy.calls()); got != 0 {
		t.Errorf("dydx calls=%d want 0 (cooldown active)", got)
	}
	if got := len(bm.calls()); got != 0 {
		t.Errorf("bitmex calls=%d want 0 (cooldown active)", got)
	}
}

// TestAutoOpen_SkipsWhenSpreadBelowThreshold — spread 5% APR vs threshold 20% → no open.
func TestAutoOpen_SkipsWhenSpreadBelowThreshold(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	cfg := defaultAutoCfg()
	cfg.AutoOpenMinAPRPct = 20.0

	// Spread of about 5% APR (long: -0.0001/h * 24*365 ≈ -87.6%, short: +0.00001/8h * 3*365 ≈ 1.1%
	// → spread ≈ 87.6 + 1.1 ≈ 88.7%? — adjust to actually be small).
	// Easier: set both to small same-magnitude rates with same interval so spread per-period is
	// tiny: long=-0.000005/h, short=+0.000005/h, interval=8h → spread = 0.00001/8h.
	// annualize = 0.00001 * (24*365/8) = 0.01095 → 1.095% APR.
	ms.setLiveFundingRow("dydx", "ETH", -0.000005, 8, time.Now())
	ms.setLiveFundingRow("bitmex", "ETH", 0.000005, 8, time.Now())

	tryAutoOpen(context.Background(), d, cfg)

	if got := len(dy.calls()); got != 0 {
		t.Errorf("dydx calls=%d want 0 (spread below threshold)", got)
	}
	if got := len(bm.calls()); got != 0 {
		t.Errorf("bitmex calls=%d want 0 (spread below threshold)", got)
	}
}

// TestAutoOpen_OpensWhenAllConditionsMet — clean state, spread > threshold,
// sufficient balances → calls openPosition with auto-sized notional + default leverage.
func TestAutoOpen_OpensWhenAllConditionsMet(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	cfg := defaultAutoCfg()

	// Spread well above 20% threshold.
	// long: -0.0001/h * 24*365 = -87.6%, short: +0.0003/8h * 3*365 = +32.85%.
	// spread per period (using max interval 8h): -(-0.0001) + 0.0003 = 0.0004
	// Wait — spread sign convention is per-period, but rates are at different intervals.
	// liveSpreadAPR uses spread = -rateLong + rateShort, then annualize at max interval.
	// rateLong=-0.0001, rateShort=0.0003, intervalH=max(1,8)=8.
	// spread_per_period = -(-0.0001) + 0.0003 = 0.0004
	// apr = 0.0004 * (24*365/8) = 0.4380 → 43.80% > 20%. Good.
	ms.setLiveFundingRow("dydx", "ETH", -0.0001, 1, time.Now())
	ms.setLiveFundingRow("bitmex", "ETH", 0.0003, 8, time.Now())

	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 60, TotalEquityUSD: 60, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 100, TotalEquityUSD: 100, Currency: "MIXED"}

	// openPosition needs preflight + place-order responses.
	installPreflightForOpen(dy, bm)
	// T-099: pin per-contract USD value so the snap step is the identity here
	// and the legacy 210 expectation still holds. Snap math itself is covered
	// by TestComputeAutoNotional_SnapsTo* in lifecycle_test.go.
	overrideContractUSD(t, 1.0)
	// T-092: stub the BitMEX mark-price fetch (mock isn't *BitMEXClient so the
	// hookable var must be replaced for the test path).
	{
		prev := fetchBitmexMarkPrice
		fetchBitmexMarkPrice = func(_ context.Context, _ *deps, _ string) (float64, error) {
			return 2000, nil
		}
		t.Cleanup(func() { fetchBitmexMarkPrice = prev })
	}
	dy.placeResps = []orderResp{{res: &OrderResult{OrderID: "L", FilledSize: 0.105, FilledPrice: 2000, Status: "filled", FeeUSD: 0.5}}}
	bm.placeResps = []orderResp{{res: &OrderResult{OrderID: "S", FilledSize: 0.105, FilledPrice: 2000, Status: "filled", FeeUSD: 0.5}}}

	tryAutoOpen(context.Background(), d, cfg)

	// Verify a position row exists in 'holding' state with the auto-sized notional + default leverage.
	var pos *ArbPosition
	for _, p := range ms.positions {
		pos = p
	}
	if pos == nil {
		t.Fatalf("expected one position recorded")
	}
	if pos.Status != "holding" {
		t.Errorf("status=%q want holding", pos.Status)
	}
	wantNotional := 60.0 * 0.7 * float64(cfg.DefaultLeverage) // min(60,100)*0.7*5 = 210
	if pos.NotionalUSD < wantNotional-0.5 || pos.NotionalUSD > wantNotional+0.5 {
		t.Errorf("notional=%f want %f", pos.NotionalUSD, wantNotional)
	}
	if pos.Leverage != cfg.DefaultLeverage {
		t.Errorf("leverage=%d want %d", pos.Leverage, cfg.DefaultLeverage)
	}
	if got := len(dy.calls()); got != 1 {
		t.Errorf("dydx PlaceMarketOrder calls=%d want 1", got)
	}
	if got := len(bm.calls()); got != 1 {
		t.Errorf("bitmex PlaceMarketOrder calls=%d want 1", got)
	}
}

// TestAutoOpen_LogsErrorOnInsufficientCapital — capital too low → no open,
// the failed-alert path is exercised (no panic, no order placed).
func TestAutoOpen_LogsErrorOnInsufficientCapital(t *testing.T) {
	d, ms, dy, bm := newTestDeps(t)
	cfg := defaultAutoCfg()

	// Spread above threshold.
	ms.setLiveFundingRow("dydx", "ETH", -0.0001, 1, time.Now())
	ms.setLiveFundingRow("bitmex", "ETH", 0.0003, 8, time.Now())

	// dYdX has $1 free → min(1,100)*0.7*5 = $3.50 < MinNotionalUSD=$20 → error.
	dy.balance = &AccountBalance{Exchange: "dydx", FreeUSD: 1, TotalEquityUSD: 1, Currency: "USDC"}
	bm.balance = &AccountBalance{Exchange: "bitmex", FreeUSD: 100, TotalEquityUSD: 100, Currency: "MIXED"}

	tryAutoOpen(context.Background(), d, cfg)

	if got := len(dy.calls()); got != 0 {
		t.Errorf("dydx calls=%d want 0 (no open on insufficient capital)", got)
	}
	if got := len(bm.calls()); got != 0 {
		t.Errorf("bitmex calls=%d want 0 (no open on insufficient capital)", got)
	}
	if len(ms.positions) != 0 {
		t.Errorf("no position should be inserted when capital is insufficient")
	}
}

// preserve "errors" import for future use (currently used).
var _ = errors.New

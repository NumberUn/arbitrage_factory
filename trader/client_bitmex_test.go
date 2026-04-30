package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.uber.org/zap"
)

// TestGetPositions_QuantoSOLUSD_UsesHomeNotional verifies the fix for T-088c.
//
// Bug context: BitMEX SOLUSD is a QUANTO contract (multiplier=100, isInverse=false,
// settlCurrency=XBt), not a $1-inverse. The previous code computed
//   size = currentQty / avgEntryPrice
// which is correct only for $1-inverse contracts. For quanto SOLUSD it produced a
// value off by a factor of (BTCUSD / 100): for currentQty=38 and avgEntryPrice=85.86
// it displayed 0.4426 SOL, while the real position size (per BitMEX `homeNotional`)
// was ~2.866 SOL. The fix uses `homeNotional` — the canonical base-currency size
// that BitMEX provides for both inverse and quanto contracts.
func TestGetPositions_QuantoSOLUSD_UsesHomeNotional(t *testing.T) {
	// Synthetic BitMEX /api/v1/position response for a SOLUSD short. Numbers come
	// from the live bug: 38 contracts short, avgEntryPrice $85.86, real size ~2.866 SOL.
	body := `[{
		"symbol":"SOLUSD",
		"currentQty":-38,
		"homeNotional":-2.866,
		"foreignNotional":246.0,
		"avgEntryPrice":85.86,
		"markPrice":85.86,
		"unrealisedPnl":0,
		"liquidationPrice":150.0,
		"timestamp":"2026-04-29T12:00:00.000Z"
	}]`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/position" {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(body))
	}))
	defer srv.Close()

	prev := bitmexRESTBase
	bitmexRESTBase = srv.URL
	defer func() { bitmexRESTBase = prev }()

	c := NewBitMEXClient("k", "s", 5, nil, zap.NewNop())
	positions, err := c.GetPositions(context.Background())
	if err != nil {
		t.Fatalf("GetPositions: %v", err)
	}
	if len(positions) != 1 {
		t.Fatalf("expected 1 position, got %d", len(positions))
	}
	p := positions[0]
	if p.Side != SideSell {
		t.Errorf("expected SideSell, got %v", p.Side)
	}
	// Must equal homeNotional (2.866), NOT the buggy 38/85.86 = 0.4426.
	want := 2.866
	if diff := p.Size - want; diff > 0.001 || diff < -0.001 {
		t.Errorf("Size = %v, want %v (bug would produce 0.4426)", p.Size, want)
	}
	// Sanity: the buggy value must NOT appear.
	if p.Size > 0.4 && p.Size < 0.5 {
		t.Errorf("Size %v looks like the old inverse-formula bug (~0.4426)", p.Size)
	}
}

// TestBitmexContractQty_QuantoSOLUSD verifies the QUANTO sizing fix (T-088d).
//
// Before the fix: bitmexContractQty assumed every BitMEX contract = $1 USD and
// computed orderQty = round(sizeBase * refPrice). For SOLUSD (a QUANTO perp,
// multiplier=100, isQuanto=true, settl=XBt) this produced a value ~6× too
// large. Live empirical check (BitMEX 2026-04-30):
//   homeNotional24h / volume24h = multiplier × 1e-8 × xbtVwap
//   ETHUSD: 100 × 1e-8 × ~76000 ≈ 0.076 ETH/contract  (matches 0.076)
//   SOLUSD: 100 × 1e-8 × ~76000 ≈ 0.076 SOL/contract  (matches 0.076)
//
// Correct formula: orderQty = round( sizeBase / (multiplier × 1e-8 × xbtPrice) ).
func TestBitmexContractQty_QuantoSOLUSD(t *testing.T) {
	c := NewBitMEXClient("k", "s", 5, nil, zap.NewNop())
	// Populate WS-cached XBTUSD mid (the only price input that matters for
	// quanto sizing — SOL's own price does NOT enter).
	c.lastMid.Store("XBTUSD", 80000.0)

	// 1 SOL short, BTC=$80000, multiplier=100.
	//   btcPerContract = 100 * 1e-8 * 80000 = 0.08 BTC/contract
	//   orderQty = round(1.0 / 0.08) = round(12.5) = 13.
	got := c.bitmexContractQty("SOLUSD", 1.0, 0)
	if got != 13 {
		t.Errorf("SOLUSD qty=%f want 13 (= round(1.0 / (100 * 1e-8 * 80000)))", got)
	}

	// Pre-fix bug check: the old code would have returned round(1.0 * 85) = 85
	// when refPrice was the SOL mark, or some other dilution. Make sure we're
	// nowhere near that regime.
	if got >= 50 {
		t.Errorf("SOLUSD qty=%f looks like the old `size*price` bug (would be ~85 at SOL=$85)", got)
	}
}

// TestBitmexContractQty_QuantoETHUSD verifies the QUANTO sizing for the
// funding-arb hedge (Scenario E uses ETHUSD short on BitMEX).
func TestBitmexContractQty_QuantoETHUSD(t *testing.T) {
	c := NewBitMEXClient("k", "s", 5, nil, zap.NewNop())
	c.lastMid.Store("XBTUSD", 80000.0)

	// 0.5 ETH short, BTC=$80000, multiplier=100.
	//   btcPerContract = 100 * 1e-8 * 80000 = 0.08 BTC/contract
	//   orderQty = round(0.5 / 0.08) = round(6.25) = 6.
	got := c.bitmexContractQty("ETHUSD", 0.5, 0)
	if got != 6 {
		t.Errorf("ETHUSD qty=%f want 6", got)
	}
}

// TestBitmexContractQty_InverseXBTUSD keeps the inverse path verified.
func TestBitmexContractQty_InverseXBTUSD(t *testing.T) {
	c := NewBitMEXClient("k", "s", 5, nil, zap.NewNop())
	c.lastMid.Store("XBTUSD", 80000.0)

	// 0.01 BTC, BTC=$80000 → orderQty = round(0.01 * 80000) = 800.
	got := c.bitmexContractQty("XBTUSD", 0.01, 0)
	if got != 800 {
		t.Errorf("XBTUSD qty=%f want 800", got)
	}
}

// TestGetPositions_FallbackWhenHomeNotionalMissing keeps the legacy inverse path
// alive for old captures / mocks that omit homeNotional.
func TestGetPositions_FallbackWhenHomeNotionalMissing(t *testing.T) {
	body := `[{
		"symbol":"XBTUSD",
		"currentQty":1000,
		"avgEntryPrice":80000,
		"unrealisedPnl":0,
		"liquidationPrice":0,
		"timestamp":"2026-04-29T12:00:00.000Z"
	}]`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(body))
	}))
	defer srv.Close()

	prev := bitmexRESTBase
	bitmexRESTBase = srv.URL
	defer func() { bitmexRESTBase = prev }()

	c := NewBitMEXClient("k", "s", 5, nil, zap.NewNop())
	positions, err := c.GetPositions(context.Background())
	if err != nil {
		t.Fatalf("GetPositions: %v", err)
	}
	if len(positions) != 1 {
		t.Fatalf("expected 1 position, got %d", len(positions))
	}
	// Fallback: contracts/avgEntryPrice = 1000/80000 = 0.0125 BTC.
	want := 0.0125
	if diff := positions[0].Size - want; diff > 1e-6 || diff < -1e-6 {
		t.Errorf("Size = %v, want %v", positions[0].Size, want)
	}
}

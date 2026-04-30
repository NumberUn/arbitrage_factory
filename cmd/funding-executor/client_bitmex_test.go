package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.uber.org/zap"
)

func mustZapNop() *zap.Logger { return zap.NewNop() }

// =============================================================================
// Unit tests for BitMEX contract-type sizing (T-091 + T-098).
//
// We don't hit the live API — we install synthetic instrument records in the
// cache via setInstrumentForTest and call contractQtyForOrder directly.
//
// Per-type formulas (verified live against /api/v1/instrument 2026-04-30):
//
//   INVERSE (XBTUSD, multiplier=-1e8, isInverse=true, settl=XBt)
//     1 contract = $1 USD. orderQty = round(sizeBase * indexPrice).
//
//   QUANTO  (ETHUSD/SOLUSD, multiplier=100, isQuanto=true, settl=XBt)
//     orderQty = round( sizeBase / (multiplier × 1e-8 × xbtPrice) ).
//     The base-asset exposure per contract is anchored to BTC, NOT the index
//     asset. The index price (ETH or SOL) is irrelevant for sizing.
//
//   LINEAR  (XBTUSDT, lotSize=100, underlyingToPositionMultiplier=1e6, settl=USDt)
//     orderQty = round(sizeBase * underlyingToPositionMultiplier / lotSize) * lotSize.
// =============================================================================

func TestContractQty_Inverse(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "XBTUSD", IsInverse: true, IsQuanto: false,
		Multiplier: -100000000, LotSize: 100, SettlCurrency: "XBt",
	}
	b.setInstrumentForTest(inst)
	// Inverse XBTUSD: 0.01 BTC at $80000 → orderQty = 0.01 * 80000 = 800 USD contracts.
	got, err := b.contractQtyForOrder(inst, 0.01, 80000, 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 800 {
		t.Errorf("inverse qty=%f want 800", got)
	}
}

func TestContractQty_QuantoETHUSD(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "ETHUSD", IsInverse: false, IsQuanto: true,
		Multiplier: 100, LotSize: 1, SettlCurrency: "XBt",
	}
	b.setInstrumentForTest(inst)
	// ETHUSD QUANTO: 0.5 ETH, BTC=$80000, multiplier=100.
	//   btcPerContract = 100 * 1e-8 * 80000 = 0.08 BTC/contract
	//   orderQty = round(0.5 / 0.08) = round(6.25) = 6.
	got, err := b.contractQtyForOrder(inst, 0.5, 2000 /* ETH price (ignored for quanto) */, 80000 /* BTC price */)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 6 {
		t.Errorf("quanto ETHUSD qty=%f want 6 (= round(0.5 / (100 * 1e-8 * 80000)))", got)
	}
}

func TestContractQty_QuantoSOLUSD(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "SOLUSD", IsInverse: false, IsQuanto: true,
		Multiplier: 100, LotSize: 1, SettlCurrency: "XBt",
	}
	b.setInstrumentForTest(inst)
	// SOLUSD QUANTO: 1 SOL, BTC=$80000, multiplier=100.
	//   btcPerContract = 100 * 1e-8 * 80000 = 0.08 BTC/contract
	//   orderQty = round(1.0 / 0.08) = round(12.5) = 13 (Go round-half-away-from-zero).
	got, err := b.contractQtyForOrder(inst, 1.0, 100 /* SOL price (ignored for quanto) */, 80000)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 13 {
		t.Errorf("quanto SOLUSD qty=%f want 13", got)
	}
}

func TestContractQty_QuantoZeroBTCPriceRejected(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "ETHUSD", IsInverse: false, IsQuanto: true,
		Multiplier: 100, LotSize: 1, SettlCurrency: "XBt",
	}
	b.setInstrumentForTest(inst)
	if _, err := b.contractQtyForOrder(inst, 0.5, 2000, 0); err == nil {
		t.Errorf("expected rejection for quanto sizing with zero xbtPrice")
	}
}

func TestContractQty_QuantoNonWhitelistedRejected(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "DOGEUSD", IsInverse: false, IsQuanto: true,
		Multiplier: 100000, LotSize: 1, SettlCurrency: "XBt",
	}
	b.setInstrumentForTest(inst)
	// Non-whitelisted quanto rejected even though formula generalises.
	if _, err := b.contractQtyForOrder(inst, 100.0, 0.10, 80000); err == nil {
		t.Errorf("expected rejection for non-whitelisted quanto DOGEUSD")
	}
}

func TestContractQty_LinearXBTUSDT(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	// XBTUSDT linear: lotSize=100, underlyingToPositionMultiplier=1e6.
	inst := &bitmexInstrument{
		Symbol: "XBTUSDT", IsInverse: false, IsQuanto: false,
		Multiplier: 1, LotSize: 100, UnderlyingToPositionMultiplier: 1e6,
		SettlCurrency: "USDt",
	}
	b.setInstrumentForTest(inst)
	// 0.01 BTC * 1e6 = 10000 native; lot=100 → round 10000/100 = 100 lots → 10000.
	got, err := b.contractQtyForOrder(inst, 0.01, 80000, 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 10000 {
		t.Errorf("linear qty=%f want 10000", got)
	}

	// 0.001 BTC → 0.001 * 1e6 = 1000 → lot=100 → 10 lots → 1000.
	got, err = b.contractQtyForOrder(inst, 0.001, 80000, 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 1000 {
		t.Errorf("linear qty=%f want 1000", got)
	}

	// Tiny size that rounds below one lot → should clamp to one lot (100).
	got, err = b.contractQtyForOrder(inst, 0.00001, 80000, 0)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 100 {
		t.Errorf("linear min-lot qty=%f want 100", got)
	}
}

func TestContractQty_LinearMissingMultiplier(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "BAD", IsInverse: false, IsQuanto: false,
		LotSize: 100, // no multiplier
	}
	b.setInstrumentForTest(inst)
	if _, err := b.contractQtyForOrder(inst, 1.0, 100, 0); err == nil {
		t.Errorf("expected error for linear with no multiplier")
	}
}

// =============================================================================
// Wire-format end-to-end tests for PlaceMarketOrder. We stand up an httptest
// server that mimics BitMEX's /api/v1/instrument and /api/v1/order endpoints
// and assert the orderQty actually serialised to JSON.
// =============================================================================

// bitmexFakeServer is a minimal stand-in for BitMEX REST.
type bitmexFakeServer struct {
	mu             sync.Mutex
	receivedOrders []map[string]interface{} // captured POST /api/v1/order bodies
	xbtMark, ethMark, solMark float64
}

func (f *bitmexFakeServer) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/api/v1/instrument"):
			sym := r.URL.Query().Get("symbol")
			f.writeInstrument(w, sym)
		case r.Method == "POST" && r.URL.Path == "/api/v1/order":
			body, _ := io.ReadAll(r.Body)
			var m map[string]interface{}
			_ = json.Unmarshal(body, &m)
			f.mu.Lock()
			f.receivedOrders = append(f.receivedOrders, m)
			f.mu.Unlock()
			// Respond with a synthetic Filled order. AvgPx mirrors mark price
			// for the symbol; we look up which one based on the request body.
			sym, _ := m["symbol"].(string)
			qty, _ := m["orderQty"].(float64)
			avg := f.markFor(sym)
			resp := map[string]interface{}{
				"orderID":   "test-" + sym,
				"symbol":    sym,
				"side":      m["side"],
				"cumQty":    qty,
				"avgPx":     avg,
				"ordStatus": "Filled",
				"timestamp": "2026-04-30T12:00:00.000Z",
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
		default:
			http.Error(w, "unexpected: "+r.Method+" "+r.URL.Path, 404)
		}
	}
}

func (f *bitmexFakeServer) writeInstrument(w http.ResponseWriter, sym string) {
	var body string
	switch sym {
	case "XBTUSD":
		body = `[{"symbol":"XBTUSD","isInverse":true,"isQuanto":false,"multiplier":-100000000,"lotSize":100,"settlCurrency":"XBt","tickSize":0.5,"markPrice":` + ftoa(f.xbtMark) + `,"lastPrice":` + ftoa(f.xbtMark) + `}]`
	case "ETHUSD":
		body = `[{"symbol":"ETHUSD","isInverse":false,"isQuanto":true,"multiplier":100,"lotSize":1,"settlCurrency":"XBt","tickSize":0.05,"markPrice":` + ftoa(f.ethMark) + `,"lastPrice":` + ftoa(f.ethMark) + `,"quoteToSettleMultiplier":1318}]`
	case "SOLUSD":
		body = `[{"symbol":"SOLUSD","isInverse":false,"isQuanto":true,"multiplier":100,"lotSize":1,"settlCurrency":"XBt","tickSize":0.01,"markPrice":` + ftoa(f.solMark) + `,"lastPrice":` + ftoa(f.solMark) + `,"quoteToSettleMultiplier":1318}]`
	default:
		http.Error(w, "unknown symbol", 404)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(body))
}

func (f *bitmexFakeServer) markFor(sym string) float64 {
	switch sym {
	case "XBTUSD":
		return f.xbtMark
	case "ETHUSD":
		return f.ethMark
	case "SOLUSD":
		return f.solMark
	}
	return 0
}

// ftoa renders a float without scientific notation for JSON embedding.
func ftoa(f float64) string {
	b, _ := json.Marshal(f)
	return string(b)
}

// TestPlaceMarketOrder_WireFormat_ScenarioE asserts that a Scenario E open
// (BitMEX leg of $300 USD-notional) produces the correct orderQty wire values
// for both ETHUSD (quanto) and XBTUSD (inverse) at realistic prices.
//
// Inputs (mirror the live system's Scenario E open at notional=$300, lev=1):
//   ETH = $2000, BTC = $80000.
//   Per-leg base sizes from lifecycle.go (sizeShort = notional / mark):
//     sizeShort  (ETHUSD) = 300/2000 = 0.15 ETH
//     sizeHedge  (XBTUSD) = 300/80000 = 0.00375 BTC
//
// Expected orderQty values:
//   ETHUSD (QUANTO, mult=100): 0.15 / (100*1e-8*80000) = 0.15/0.08 = 1.875 → round = 2
//   XBTUSD (INVERSE):          round(0.00375 * 80000) = round(300) = 300
//
// Note: 2 contracts of ETHUSD is a chunky-rounding artifact at small notional
// — at $300 the BitMEX QUANTO contract granularity (~$155/contract at these
// prices) makes the position lumpy. This is a real on-exchange constraint,
// not a bug.
func TestPlaceMarketOrder_WireFormat_ScenarioE(t *testing.T) {
	srv := &bitmexFakeServer{
		xbtMark: 80000,
		ethMark: 2000,
	}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()

	prev := bitmexRESTBase
	bitmexRESTBase = ts.URL
	defer func() { bitmexRESTBase = prev }()

	c := NewBitMEXClient("", "", 7.5, mustZapNop())
	ctx := context.Background()

	// ETHUSD short (0.15 ETH).
	res, err := c.PlaceMarketOrder(ctx, MarketOrder{Symbol: "ETHUSD", Side: SideSell, Size: 0.15})
	if err != nil {
		t.Fatalf("ETHUSD order: %v", err)
	}
	if res.Status != "filled" {
		t.Errorf("ETHUSD status=%q want filled", res.Status)
	}

	// XBTUSD short (0.00375 BTC).
	res, err = c.PlaceMarketOrder(ctx, MarketOrder{Symbol: "XBTUSD", Side: SideSell, Size: 0.00375})
	if err != nil {
		t.Fatalf("XBTUSD order: %v", err)
	}
	if res.Status != "filled" {
		t.Errorf("XBTUSD status=%q want filled", res.Status)
	}

	// Inspect the captured bodies.
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.receivedOrders) != 2 {
		t.Fatalf("expected 2 orders captured, got %d", len(srv.receivedOrders))
	}
	gotETHQty := srv.receivedOrders[0]["orderQty"].(float64)
	if gotETHQty != 2 {
		t.Errorf("ETHUSD orderQty=%v want 2 (= round(0.15 / (100*1e-8*80000)))", gotETHQty)
	}
	gotBTCQty := srv.receivedOrders[1]["orderQty"].(float64)
	if gotBTCQty != 300 {
		t.Errorf("XBTUSD orderQty=%v want 300 (= round(0.00375 * 80000))", gotBTCQty)
	}
}

// TestPlaceMarketOrder_WireFormat_QuantoSOLUSD asserts the SOLUSD QUANTO bug
// is fixed end-to-end (T-088d). At SOL=$85, BTC=$80000, sending a request for
// 1 SOL must produce orderQty=13, NOT 85 (the old `size*price` bug).
func TestPlaceMarketOrder_WireFormat_QuantoSOLUSD(t *testing.T) {
	srv := &bitmexFakeServer{
		xbtMark: 80000,
		solMark: 85,
	}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()

	prev := bitmexRESTBase
	bitmexRESTBase = ts.URL
	defer func() { bitmexRESTBase = prev }()

	c := NewBitMEXClient("", "", 7.5, mustZapNop())

	// Note: the funding-executor whitelist currently rejects SOLUSD only at the
	// contractQtyForOrder layer; we test the full PlaceMarketOrder path here to
	// confirm the formula end-to-end. To exercise the quanto branch, we expand
	// the contractQtyForOrder whitelist to cover SOLUSD (already done in this
	// patch). If you re-narrow the whitelist, this test will start failing with
	// the rejection error — that's intentional.
	_, err := c.PlaceMarketOrder(context.Background(), MarketOrder{Symbol: "SOLUSD", Side: SideSell, Size: 1.0})
	if err != nil {
		t.Fatalf("SOLUSD order: %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.receivedOrders) != 1 {
		t.Fatalf("expected 1 order captured, got %d", len(srv.receivedOrders))
	}
	got := srv.receivedOrders[0]["orderQty"].(float64)
	if got != 13 {
		t.Errorf("SOLUSD orderQty=%v want 13 (= round(1.0 / (100*1e-8*80000)))", got)
	}
	// Sanity: pre-fix bug would have produced round(1*85) = 85.
	if got == 85 {
		t.Errorf("SOLUSD orderQty=%v matches the old `size*price` bug exactly", got)
	}
}

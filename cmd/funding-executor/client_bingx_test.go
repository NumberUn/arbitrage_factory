package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// =============================================================================
// BingX client unit tests — T-131.
//
// All HTTP traffic is intercepted by httptest.Server and the client is
// constructed with BaseURL pointing at the test server. The signature path is
// exercised end-to-end (every test request goes through doRequest's
// timestamp+signature assembly), and one dedicated golden-vector test pins
// the (queryString, secret) → signature mapping so future refactors can't
// silently break HMAC.
// =============================================================================

const (
	testBingXKey    = "test-api-key"
	testBingXSecret = "test-api-secret"
)

func newTestBingXClient(t *testing.T, baseURL string) *BingXClient {
	t.Helper()
	c, err := NewBingXClient(BingXOpts{
		APIKey:      testBingXKey,
		APISecret:   testBingXSecret,
		BaseURL:     baseURL,
		HTTPTimeout: 5 * time.Second,
	}, mustZapNop())
	if err != nil {
		t.Fatalf("NewBingXClient: %v", err)
	}
	return c
}

// requireSignedRequest asserts the request carries the BingX auth header and a
// signature query param. Returns the parsed query for further assertions.
func requireSignedRequest(t *testing.T, r *http.Request) url.Values {
	t.Helper()
	if got := r.Header.Get("X-BX-APIKEY"); got != testBingXKey {
		t.Errorf("X-BX-APIKEY=%q want %q", got, testBingXKey)
	}
	q := r.URL.Query()
	if q.Get("timestamp") == "" {
		t.Errorf("missing timestamp query param")
	}
	if q.Get("signature") == "" {
		t.Errorf("missing signature query param")
	}
	return q
}

// TestBingXClient_HMACSignature_Stable pins one (queryString, secret) →
// expected signature so any HMAC regression breaks this test loudly.
//
// The expected signature was computed by computing
//
//	hex(HMAC_SHA256("test-api-secret",
//	  "symbol=SEI-USDT&side=BUY&type=MARKET&quantity=10&timestamp=1714600000000"))
//
// in-process at test write time (T-131). The bingxSign helper is the byte-for-
// byte port of the trader client's signing path; the value below is a fixed
// reference — if the helper or the canonicalisation ever change, this test
// will fail and force a deliberate review.
func TestBingXClient_HMACSignature_Stable(t *testing.T) {
	q := "symbol=SEI-USDT&side=BUY&type=MARKET&quantity=10&timestamp=1714600000000"
	got := bingxSign("test-api-secret", q)
	const want = "5ec10931e76ea5f940545ccf519b0a82c6b818fbff7783acf0a7576027230af5"
	if got != want {
		t.Fatalf("signature mismatch:\n  got  %s\n  want %s", got, want)
	}
}

// TestBingXClient_GetAccountBalance — server returns balance JSON, client
// surfaces TotalEquityUSD/FreeUSD/Currency correctly.
func TestBingXClient_GetAccountBalance(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/openApi/swap/v2/user/balance" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		requireSignedRequest(t, r)
		_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"balance":{
			"asset":"USDT","balance":"12345.67","availableMargin":"9876.54",
			"unrealizedProfit":"12.30"}}}`)
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	bal, err := c.GetAccountBalance(context.Background())
	if err != nil {
		t.Fatalf("GetAccountBalance: %v", err)
	}
	if bal.Exchange != "bingx" {
		t.Errorf("Exchange=%q want bingx", bal.Exchange)
	}
	if bal.TotalEquityUSD != 12345.67 {
		t.Errorf("TotalEquityUSD=%v want 12345.67", bal.TotalEquityUSD)
	}
	if bal.FreeUSD != 9876.54 {
		t.Errorf("FreeUSD=%v want 9876.54", bal.FreeUSD)
	}
	if bal.Currency != "USDT" {
		t.Errorf("Currency=%q want USDT", bal.Currency)
	}
	if !strings.Contains(bal.Raw, `"balance":"12345.67"`) {
		t.Errorf("Raw missing balance: %s", bal.Raw)
	}
}

// TestBingXClient_GetPosition_LongOneWay — one-way mode, positionSide=BOTH,
// positive amount → positive Size. Verifies maintMargin/initialMargin parsing
// and EquityUSD plumb-through via the embedded /balance call.
func TestBingXClient_GetPosition_LongOneWay(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/openApi/swap/v2/user/positions":
			requireSignedRequest(t, r)
			if got := r.URL.Query().Get("symbol"); got != "SEI-USDT" {
				t.Errorf("symbol query=%q want SEI-USDT", got)
			}
			_, _ = io.WriteString(w, `{"code":0,"msg":"","data":[{
				"symbol":"SEI-USDT","positionSide":"BOTH","positionAmt":"123.45",
				"avgPrice":"0.4321","markPrice":"0.4322","initialMargin":"100.0",
				"maintMargin":"5.5","unrealizedProfit":"1.23","leverage":"5"
			}]}`)
		case "/openApi/swap/v2/user/balance":
			_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"balance":{
				"asset":"USDT","balance":"5000.0","availableMargin":"3000.0"}}}`)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	pos, err := c.GetPosition(context.Background(), "SEI-USDT")
	if err != nil {
		t.Fatalf("GetPosition: %v", err)
	}
	if pos.Symbol != "SEI-USDT" {
		t.Errorf("Symbol=%q want SEI-USDT", pos.Symbol)
	}
	if pos.Size != 123.45 {
		t.Errorf("Size=%v want 123.45 (one-way long)", pos.Size)
	}
	if pos.MarkPrice != 0.4322 {
		t.Errorf("MarkPrice=%v want 0.4322", pos.MarkPrice)
	}
	if pos.MaintenanceMargin != 5.5 {
		t.Errorf("MaintenanceMargin=%v want 5.5", pos.MaintenanceMargin)
	}
	if pos.MarginUsedUSD != 100.0 {
		t.Errorf("MarginUsedUSD=%v want 100.0", pos.MarginUsedUSD)
	}
	if pos.EquityUSD != 5000.0 {
		t.Errorf("EquityUSD=%v want 5000.0 (T-125 plumb-through)", pos.EquityUSD)
	}
}

// TestBingXClient_GetPosition_ShortHedge — hedge mode, positionSide=SHORT →
// negative Size regardless of positionAmt sign.
func TestBingXClient_GetPosition_ShortHedge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/openApi/swap/v2/user/positions":
			_, _ = io.WriteString(w, `{"code":0,"msg":"","data":[{
				"symbol":"SEI-USDT","positionSide":"SHORT","positionAmt":"500",
				"avgPrice":"0.4321","markPrice":"0.4322","initialMargin":"43.21",
				"maintMargin":"2.16"
			}]}`)
		case "/openApi/swap/v2/user/balance":
			_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"balance":{
				"asset":"USDT","balance":"1000.0","availableMargin":"800.0"}}}`)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	pos, err := c.GetPosition(context.Background(), "SEI-USDT")
	if err != nil {
		t.Fatalf("GetPosition: %v", err)
	}
	if pos.Size != -500 {
		t.Errorf("Size=%v want -500 (hedge short)", pos.Size)
	}
}

// TestBingXClient_GetPosition_NoOpen — empty data array → zero Size, error
// nil. Same convention as BitMEX/dYdX/Hyperliquid.
func TestBingXClient_GetPosition_NoOpen(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/openApi/swap/v2/user/positions":
			_, _ = io.WriteString(w, `{"code":0,"msg":"","data":[]}`)
		case "/openApi/swap/v2/user/balance":
			_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"balance":{
				"asset":"USDT","balance":"100.0","availableMargin":"100.0"}}}`)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	pos, err := c.GetPosition(context.Background(), "SEI-USDT")
	if err != nil {
		t.Fatalf("GetPosition: %v", err)
	}
	if pos.Size != 0 {
		t.Errorf("Size=%v want 0 (no open position)", pos.Size)
	}
	if pos.EquityUSD != 100.0 {
		t.Errorf("EquityUSD=%v want 100.0 (still surfaced when no position)", pos.EquityUSD)
	}
}

// TestBingXClient_GetCurrentFunding — premiumIndex is parsed; Rate, interval,
// and NextFundingTs all populated.
func TestBingXClient_GetCurrentFunding(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/openApi/swap/v2/quote/premiumIndex" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{
			"symbol":"SEI-USDT","markPrice":"0.4322","indexPrice":"0.4319",
			"lastFundingRate":"-0.00005300","nextFundingTime":1777392000000,
			"fundingIntervalHours":8}}`)
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	f, err := c.GetCurrentFunding(context.Background(), "SEI-USDT")
	if err != nil {
		t.Fatalf("GetCurrentFunding: %v", err)
	}
	if f.Rate != -0.00005300 {
		t.Errorf("Rate=%v want -0.00005300", f.Rate)
	}
	if f.IntervalHours != 8 {
		t.Errorf("IntervalHours=%d want 8", f.IntervalHours)
	}
	want := time.UnixMilli(1777392000000)
	if !f.NextFundingTs.Equal(want) {
		t.Errorf("NextFundingTs=%v want %v", f.NextFundingTs, want)
	}
}

// TestBingXClient_GetLastFundingPayment — /user/income returns one row, parsed
// into FundingPayment{Ts, Rate=0}. Rate is intentionally zero (see func
// comment in client_bingx.go).
func TestBingXClient_GetLastFundingPayment(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/openApi/swap/v2/user/income" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		q := requireSignedRequest(t, r)
		if q.Get("symbol") != "SEI-USDT" {
			t.Errorf("symbol=%q want SEI-USDT", q.Get("symbol"))
		}
		if q.Get("incomeType") != "FUNDING_FEE" {
			t.Errorf("incomeType=%q want FUNDING_FEE", q.Get("incomeType"))
		}
		_, _ = io.WriteString(w, `{"code":0,"msg":"","data":[{
			"symbol":"SEI-USDT","incomeType":"FUNDING_FEE","income":"-0.5234",
			"asset":"USDT","time":1714600000000,"info":"FUNDING_FEE",
			"tranId":12345,"tradeId":""}]}`)
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	fp, err := c.GetLastFundingPayment(context.Background(), "SEI-USDT")
	if err != nil {
		t.Fatalf("GetLastFundingPayment: %v", err)
	}
	if fp == nil {
		t.Fatalf("got nil payment, want one row")
	}
	want := time.UnixMilli(1714600000000)
	if !fp.Ts.Equal(want) {
		t.Errorf("Ts=%v want %v", fp.Ts, want)
	}
	if fp.Rate != 0 {
		t.Errorf("Rate=%v want 0 (income endpoint doesn't expose period rate)", fp.Rate)
	}
}

// TestBingXClient_GetLastFundingPayment_Empty — empty data array → (nil, nil),
// matches BitMEX/dYdX/Hyperliquid.
func TestBingXClient_GetLastFundingPayment_Empty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"code":0,"msg":"","data":[]}`)
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	fp, err := c.GetLastFundingPayment(context.Background(), "SEI-USDT")
	if err != nil {
		t.Fatalf("GetLastFundingPayment: %v", err)
	}
	if fp != nil {
		t.Errorf("got %+v, want nil for empty income response", fp)
	}
}

// TestBingXClient_PlaceMarketOrder_Filled — server returns FILLED on the place
// call, no polling needed.
func TestBingXClient_PlaceMarketOrder_Filled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/openApi/swap/v2/trade/order" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Method != "POST" {
			t.Errorf("method=%s want POST", r.Method)
		}
		q := requireSignedRequest(t, r)
		if q.Get("symbol") != "SEI-USDT" {
			t.Errorf("symbol=%q want SEI-USDT", q.Get("symbol"))
		}
		if q.Get("side") != "BUY" {
			t.Errorf("side=%q want BUY", q.Get("side"))
		}
		if q.Get("type") != "MARKET" {
			t.Errorf("type=%q want MARKET", q.Get("type"))
		}
		if q.Get("positionSide") != "LONG" {
			t.Errorf("positionSide=%q want LONG (open long)", q.Get("positionSide"))
		}
		if q.Get("clientOrderId") != "exec-001" {
			t.Errorf("clientOrderId=%q want exec-001", q.Get("clientOrderId"))
		}
		_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"order":{
			"orderId":987654321,"clientOrderId":"exec-001","symbol":"SEI-USDT",
			"side":"BUY","avgPrice":"0.4322","executedQty":"100","status":"FILLED",
			"timestamp":1714600000000}}}`)
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	res, err := c.PlaceMarketOrder(context.Background(), MarketOrder{
		Symbol:   "SEI-USDT",
		Side:     SideBuy,
		Size:     100,
		ClientID: "exec-001",
	})
	if err != nil {
		t.Fatalf("PlaceMarketOrder: %v", err)
	}
	if res.OrderID != "987654321" {
		t.Errorf("OrderID=%q want 987654321", res.OrderID)
	}
	if res.FilledSize != 100 {
		t.Errorf("FilledSize=%v want 100", res.FilledSize)
	}
	if res.FilledPrice != 0.4322 {
		t.Errorf("FilledPrice=%v want 0.4322", res.FilledPrice)
	}
	if res.Status != "filled" {
		t.Errorf("Status=%q want filled", res.Status)
	}
	if res.Side != SideBuy {
		t.Errorf("Side=%q want buy", res.Side)
	}
}

// TestBingXClient_PlaceMarketOrder_PollUntilFilled — server returns NEW first
// then FILLED on the poll. Verifies the 5s poll-fill loop.
func TestBingXClient_PlaceMarketOrder_PollUntilFilled(t *testing.T) {
	var orderCalls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "POST":
			// initial place: status NEW, executedQty 0.
			_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"order":{
				"orderId":42,"clientOrderId":"exec-002","symbol":"SEI-USDT",
				"side":"SELL","avgPrice":"0","executedQty":"0","status":"NEW",
				"timestamp":1714600000000}}}`)
		case "GET":
			n := atomic.AddInt32(&orderCalls, 1)
			if n == 1 {
				// First poll still pending.
				_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"order":{
					"orderId":42,"symbol":"SEI-USDT","side":"SELL",
					"avgPrice":"0","executedQty":"0","status":"NEW",
					"updateTime":1714600000500}}}`)
			} else {
				// Second poll: FILLED.
				_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"order":{
					"orderId":42,"symbol":"SEI-USDT","side":"SELL",
					"avgPrice":"0.4319","executedQty":"50","status":"FILLED",
					"updateTime":1714600001000}}}`)
			}
		default:
			t.Fatalf("unexpected method %s", r.Method)
		}
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	res, err := c.PlaceMarketOrder(context.Background(), MarketOrder{
		Symbol:   "SEI-USDT",
		Side:     SideSell,
		Size:     50,
		ClientID: "exec-002",
	})
	if err != nil {
		t.Fatalf("PlaceMarketOrder: %v", err)
	}
	if res.FilledSize != 50 {
		t.Errorf("FilledSize=%v want 50 (after poll)", res.FilledSize)
	}
	if res.Status != "filled" {
		t.Errorf("Status=%q want filled", res.Status)
	}
	if res.Side != SideSell {
		t.Errorf("Side=%q want sell", res.Side)
	}
	if got := atomic.LoadInt32(&orderCalls); got < 2 {
		t.Errorf("expected ≥2 GET poll calls, got %d", got)
	}
}

// TestBingXClient_SetLeverage — server accepts both LONG and SHORT calls.
func TestBingXClient_SetLeverage(t *testing.T) {
	var seenSides []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/openApi/swap/v2/trade/leverage" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Method != "POST" {
			t.Errorf("method=%s want POST", r.Method)
		}
		q := requireSignedRequest(t, r)
		seenSides = append(seenSides, q.Get("side"))
		if q.Get("symbol") != "SEI-USDT" {
			t.Errorf("symbol=%q want SEI-USDT", q.Get("symbol"))
		}
		if got, _ := strconv.Atoi(q.Get("leverage")); got != 5 {
			t.Errorf("leverage=%q want 5", q.Get("leverage"))
		}
		_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"leverage":5,"symbol":"SEI-USDT"}}`)
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	if err := c.SetLeverage(context.Background(), "SEI-USDT", 5); err != nil {
		t.Fatalf("SetLeverage: %v", err)
	}
	if len(seenSides) != 2 {
		t.Fatalf("expected 2 leverage calls (LONG+SHORT), got %d (%v)", len(seenSides), seenSides)
	}
	gotLong := seenSides[0] == "LONG" || seenSides[1] == "LONG"
	gotShort := seenSides[0] == "SHORT" || seenSides[1] == "SHORT"
	if !gotLong || !gotShort {
		t.Errorf("expected one LONG + one SHORT call, got %v", seenSides)
	}
}

// TestBingXClient_CancelOrder — DELETE /trade/order with orderId; success.
func TestBingXClient_CancelOrder(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/openApi/swap/v2/trade/order" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Method != "DELETE" {
			t.Errorf("method=%s want DELETE", r.Method)
		}
		q := requireSignedRequest(t, r)
		if q.Get("orderId") != "987654321" {
			t.Errorf("orderId=%q want 987654321", q.Get("orderId"))
		}
		_, _ = io.WriteString(w, `{"code":0,"msg":"","data":{"order":{"orderId":987654321,"status":"CANCELED"}}}`)
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	if err := c.CancelOrder(context.Background(), "987654321"); err != nil {
		t.Fatalf("CancelOrder: %v", err)
	}
}

// TestBingXClient_ErrorCodeBubbledUp — non-zero `code` in the JSON body must
// surface as an error even on HTTP 200 (BingX never returns HTTP 4xx for
// logical errors).
func TestBingXClient_ErrorCodeBubbledUp(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"code":80014,"msg":"Symbol does not exist","data":{}}`)
	}))
	defer srv.Close()

	c := newTestBingXClient(t, srv.URL)
	_, err := c.GetCurrentFunding(context.Background(), "BAD-USDT")
	if err == nil {
		t.Fatalf("expected error for non-zero code, got nil")
	}
	if !strings.Contains(err.Error(), "80014") {
		t.Errorf("error %q does not contain code 80014", err.Error())
	}
}

// TestBingXClient_NameAndConstructor — sanity checks on Name() and the
// constructor's defaults.
func TestBingXClient_NameAndConstructor(t *testing.T) {
	c, err := NewBingXClient(BingXOpts{
		APIKey:    "k",
		APISecret: "s",
	}, mustZapNop())
	if err != nil {
		t.Fatalf("NewBingXClient: %v", err)
	}
	if c.Name() != "bingx" {
		t.Errorf("Name()=%q want bingx", c.Name())
	}
	if c.baseURL != bingxRESTBase {
		t.Errorf("default baseURL=%q want %q", c.baseURL, bingxRESTBase)
	}
	if c.httpClient.Timeout != 30*time.Second {
		t.Errorf("default timeout=%v want 30s", c.httpClient.Timeout)
	}
}


package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// BitMEX client (minimal, btc-hedger only — XBTUSD inverse exclusively)
//
// Adapted from cmd/funding-executor/client_bitmex.go. Only the subset needed
// for the standing BTC auto-hedger:
//
//   GET  /api/v1/user/margin?currency=XBt
//   GET  /api/v1/instrument?symbol=XBTUSD
//   GET  /api/v1/position?filter={"symbol":"XBTUSD"}
//   POST /api/v1/order  (market XBTUSD with optional reduceOnly)
//
// Auth: HMAC-SHA256 via api-key, api-expires, api-signature headers.
// Signature = hex(HMAC_SHA256(secret, verb + path + expires + body)).
//
// XBTUSD inverse contract math: 1 contract = $1 USD. We send orderQty as the
// integer USD notional we want to hedge.
// =============================================================================

const (
	bitmexRESTBase = "https://www.bitmex.com"
	xbtSymbol      = "XBTUSD"
)

// BitMEXClient is the btc-hedger's minimal BitMEX client.
type BitMEXClient struct {
	apiKey     string
	apiSecret  string
	httpClient *http.Client
	feeBps     float64
	log        *zap.Logger
}

// NewBitMEXClient builds a BitMEX client. feeBps is the taker fee for fee-USD
// estimation when the API does not return per-fill fees.
func NewBitMEXClient(apiKey, apiSecret string, feeBps float64, log *zap.Logger) *BitMEXClient {
	return &BitMEXClient{
		apiKey:     apiKey,
		apiSecret:  apiSecret,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		feeBps:     feeBps,
		log:        log,
	}
}

// bitmexSign computes hex(HMAC_SHA256(secret, verb + path + expires + body)).
func (b *BitMEXClient) bitmexSign(verb, path string, expires int64, body string) string {
	payload := verb + path + strconv.FormatInt(expires, 10) + body
	mac := hmac.New(sha256.New, []byte(b.apiSecret))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// doRequest performs a signed REST call.
func (b *BitMEXClient) doRequest(ctx context.Context, verb, path, body string) (json.RawMessage, error) {
	url := bitmexRESTBase + path
	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, verb, url, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("bitmex request: %w", err)
	}
	expires := time.Now().Unix() + 5
	sig := b.bitmexSign(verb, path, expires, body)
	if b.apiKey != "" {
		req.Header.Set("api-key", b.apiKey)
		req.Header.Set("api-expires", strconv.FormatInt(expires, 10))
		req.Header.Set("api-signature", sig)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("bitmex http: %w", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("bitmex read: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("bitmex %s %s: status %d: %s", verb, path, resp.StatusCode, string(respBody))
	}
	return json.RawMessage(respBody), nil
}

// fetchMarkPrice retrieves the current mark price for XBTUSD.
func (b *BitMEXClient) fetchMarkPrice(ctx context.Context) (float64, error) {
	raw, err := b.doRequest(ctx, "GET", "/api/v1/instrument?symbol="+xbtSymbol, "")
	if err != nil {
		return 0, err
	}
	var arr []struct {
		MarkPrice float64 `json:"markPrice"`
		LastPrice float64 `json:"lastPrice"`
	}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return 0, fmt.Errorf("bitmex parse instrument: %w", err)
	}
	if len(arr) == 0 {
		return 0, fmt.Errorf("bitmex: instrument %s not found", xbtSymbol)
	}
	if arr[0].MarkPrice > 0 {
		return arr[0].MarkPrice, nil
	}
	return arr[0].LastPrice, nil
}

// GetWalletBalance returns the XBt sub-wallet equity converted to USD via the
// XBTUSD mark price. We deliberately ignore the USDt sub-wallet — only the BTC
// collateral side drifts with BTC/USD price and needs hedging.
//
// Endpoint: GET /api/v1/user/margin?currency=XBt
//   Response: { "currency": "XBt", "marginBalance": <satoshi>, ... }
func (b *BitMEXClient) GetWalletBalance(ctx context.Context) (*WalletBalance, error) {
	raw, err := b.doRequest(ctx, "GET", "/api/v1/user/margin?currency=XBt", "")
	if err != nil {
		return nil, fmt.Errorf("bitmex wallet: %w", err)
	}
	var m struct {
		Currency      string  `json:"currency"`
		MarginBalance float64 `json:"marginBalance"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("bitmex parse wallet: %w", err)
	}
	if m.Currency != "XBt" {
		return nil, fmt.Errorf("bitmex wallet: unexpected currency %q", m.Currency)
	}

	mark, err := b.fetchMarkPrice(ctx)
	if err != nil {
		return nil, fmt.Errorf("bitmex mark: %w", err)
	}
	if mark <= 0 {
		return nil, fmt.Errorf("bitmex: zero mark price for XBTUSD")
	}

	xbt := m.MarginBalance / 1e8
	return &WalletBalance{
		XBtSatoshi: m.MarginBalance,
		XBT:        xbt,
		MarkPrice:  mark,
		USD:        xbt * mark,
	}, nil
}

// GetXBTUSDPosition fetches the current XBTUSD position. Returns a zeroed
// PositionInfo with the live mark price if no position exists.
//
// Endpoint: GET /api/v1/position?filter={"symbol":"XBTUSD"}
//   currentQty is signed (+long, -short); for inverse contracts 1 ct = $1.
func (b *BitMEXClient) GetXBTUSDPosition(ctx context.Context) (*PositionInfo, error) {
	filter := fmt.Sprintf(`{"symbol":"%s"}`, xbtSymbol)
	path := "/api/v1/position?filter=" + filter
	raw, err := b.doRequest(ctx, "GET", path, "")
	if err != nil {
		return nil, fmt.Errorf("bitmex position: %w", err)
	}
	var items []struct {
		Symbol        string  `json:"symbol"`
		CurrentQty    float64 `json:"currentQty"`
		AvgEntryPrice float64 `json:"avgEntryPrice"`
		MarkPrice     float64 `json:"markPrice"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("bitmex parse position: %w", err)
	}
	info := &PositionInfo{Symbol: xbtSymbol}
	for _, it := range items {
		if it.Symbol != xbtSymbol {
			continue
		}
		info.CurrentQty = it.CurrentQty
		info.NotionalUSD = it.CurrentQty // 1 contract = $1
		info.MarkPrice = it.MarkPrice
		info.AvgEntry = it.AvgEntryPrice
		break
	}
	// If position is empty (or filter returned no row), pull mark from instrument
	// so callers always get a non-zero reference price.
	if info.MarkPrice <= 0 {
		mark, err := b.fetchMarkPrice(ctx)
		if err == nil {
			info.MarkPrice = mark
		}
	}
	return info, nil
}

// PlaceMarketOrder places a market XBTUSD inverse order.
//
// orderQty is sent as the contract count (USD notional, since 1 ct = $1).
// reduceOnly is set via execInst when shrinking the existing short.
func (b *BitMEXClient) PlaceMarketOrder(ctx context.Context, o MarketOrder) (*OrderResult, error) {
	if o.Symbol != xbtSymbol {
		return nil, fmt.Errorf("bitmex btc-hedger: only %s supported, got %s", xbtSymbol, o.Symbol)
	}
	qty := math.Round(o.ContractsUSD)
	if qty <= 0 {
		return nil, fmt.Errorf("bitmex: order qty rounds to zero (contracts=%.4f)", o.ContractsUSD)
	}

	side := "Buy"
	if o.Side == SideSell {
		side = "Sell"
	}

	order := map[string]interface{}{
		"symbol":      o.Symbol,
		"side":        side,
		"orderQty":    qty,
		"ordType":     "Market",
		"timeInForce": "ImmediateOrCancel",
	}
	if o.ReduceOnly {
		order["execInst"] = "ReduceOnly"
	}
	if o.ClientID != "" {
		order["clOrdID"] = o.ClientID
	}

	bodyBytes, _ := json.Marshal(order)
	raw, err := b.doRequest(ctx, "POST", "/api/v1/order", string(bodyBytes))
	if err != nil {
		return nil, err
	}

	var resp struct {
		OrderID   string  `json:"orderID"`
		Symbol    string  `json:"symbol"`
		Side      string  `json:"side"`
		CumQty    float64 `json:"cumQty"`
		AvgPx     float64 `json:"avgPx"`
		OrdStatus string  `json:"ordStatus"`
		Timestamp string  `json:"timestamp"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("bitmex parse order: %w", err)
	}

	resSide := SideBuy
	if resp.Side == "Sell" {
		resSide = SideSell
	}
	ts, _ := time.Parse(time.RFC3339Nano, resp.Timestamp)

	feeUSD := 0.0
	if b.feeBps > 0 {
		// notional in USD == cumQty (1 contract = $1 for XBTUSD inverse)
		feeUSD = resp.CumQty * (b.feeBps / 10000.0)
	}

	return &OrderResult{
		OrderID:     resp.OrderID,
		Symbol:      resp.Symbol,
		Side:        resSide,
		FilledQty:   resp.CumQty,
		FilledPrice: resp.AvgPx,
		Status:      mapBitmexStatus(resp.OrdStatus),
		FeeUSD:      feeUSD,
		Timestamp:   ts,
		RawJSON:     truncateRaw(string(raw)),
	}, nil
}

// GetLastFundingPayment fetches the most recent funding crystallization for
// the given symbol on BitMEX. Returns (nil, nil) if there is no payment yet.
//
// Endpoint (verified against analyzer/funding_research/fetch.py and
// cmd/funding-executor/client_bitmex.go):
//   GET /api/v1/funding?symbol=XBTUSD&count=1&reverse=true
// Response shape (one element when reverse+count=1):
//   { "timestamp":"<iso8601>", "symbol":"XBTUSD",
//     "fundingInterval":"2000-01-01T08:00:00.000Z",
//     "fundingRate":<num>, "fundingRateDaily":<num> }
//
// The returned FundingPayment has Ts, Rate (decimal — 0.0001 == 1 bp), Symbol,
// and IntervalHours parsed from the ISO offset. The endpoint does NOT return a
// per-row USD amount — callers compute it from the position size at the time
// of detection.
func (b *BitMEXClient) GetLastFundingPayment(ctx context.Context, symbol string) (*FundingPayment, error) {
	path := fmt.Sprintf("/api/v1/funding?symbol=%s&count=1&reverse=true", symbol)
	raw, err := b.doRequest(ctx, "GET", path, "")
	if err != nil {
		return nil, fmt.Errorf("bitmex funding: %w", err)
	}
	var arr []struct {
		Timestamp       string  `json:"timestamp"`
		Symbol          string  `json:"symbol"`
		FundingInterval string  `json:"fundingInterval"`
		FundingRate     float64 `json:"fundingRate"`
	}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, fmt.Errorf("bitmex parse funding: %w", err)
	}
	if len(arr) == 0 {
		return nil, nil
	}
	row := arr[0]
	ts, _ := time.Parse(time.RFC3339Nano, row.Timestamp)
	intervalH := 8 // default for XBTUSD inverse
	if row.FundingInterval != "" {
		if t, err := time.Parse(time.RFC3339Nano, row.FundingInterval); err == nil {
			h := t.UTC().Hour()
			if h > 0 {
				intervalH = h
			}
		}
	}
	out := &FundingPayment{
		Ts:            ts,
		Rate:          row.FundingRate,
		Symbol:        row.Symbol,
		IntervalHours: intervalH,
	}
	if out.Symbol == "" {
		out.Symbol = symbol
	}
	return out, nil
}

func mapBitmexStatus(s string) string {
	switch s {
	case "Filled":
		return "filled"
	case "PartiallyFilled":
		return "partial"
	case "Canceled":
		return "cancelled"
	case "Rejected":
		return "rejected"
	default:
		return s
	}
}

// truncateRaw clips a raw JSON snippet to 500 chars for log/audit storage.
func truncateRaw(s string) string {
	if len(s) <= 500 {
		return s
	}
	return s[:500] + "...(truncated)"
}

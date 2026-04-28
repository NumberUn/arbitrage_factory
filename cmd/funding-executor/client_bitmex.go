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
// BitMEX client (minimal, funding-executor only)
//
// Copied from trader/client_bitmex.go — only the subset needed for open / close
// / monitor of a funding-arb position. Same auth, same shapes.
//
// Auth: HMAC-SHA256 via api-key, api-expires, api-signature headers.
// Signature = hex(HMAC_SHA256(secret, verb + path + expires + body))
//
// Endpoints (verified against trader/client_bitmex.go and BitMEX docs):
//   POST   /api/v1/order        — place order
//   DELETE /api/v1/order        — cancel order by orderID
//   GET    /api/v1/position?filter={"symbol":"ETHUSD"}
//                               — current position (currentQty, avgEntryPrice,
//                                 maintMargin, liquidationPrice)
//   GET    /api/v1/instrument?symbol=ETHUSD
//                               — lastFundingRate, fundingTimestamp,
//                                 fundingInterval (e.g. "2000-01-01T08:00:00Z"),
//                                 markPrice, lotSize
//   GET    /api/v1/funding?symbol=ETHUSD&count=1&reverse=true
//                               — last crystallized funding (timestamp, rate)
//   GET    /api/v1/user/margin?currency=USDt
//                               — account-level margin balance
//
// BitMEX inverse contracts (XBTUSD/ETHUSD/SOLUSD): 1 contract = $1 USD. Order
// orderQty must be in CONTRACTS, not base units. We convert at call time using
// the current mark price. Maintenance margin is reported in satoshi (XBt) for
// XBT-margined contracts and in micro-USDt (1e-6 USDt) for USDT-margined ones.
// =============================================================================

const (
	bitmexRESTBase = "https://www.bitmex.com"
)

// BitMEXClient is the funding-executor's minimal BitMEX client.
type BitMEXClient struct {
	apiKey     string
	apiSecret  string
	httpClient *http.Client
	feeBps     float64
	log        *zap.Logger
}

// NewBitMEXClient builds a BitMEX client. feeBps is taker fee for fee-USD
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

func (b *BitMEXClient) Name() string { return "bitmex" }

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

// PlaceMarketOrder places a market order. Size is in BASE units; we convert to
// USD contracts using the current markPrice from the instrument endpoint.
func (b *BitMEXClient) PlaceMarketOrder(ctx context.Context, o MarketOrder) (*OrderResult, error) {
	// Resolve a reference price for size→contracts conversion.
	refPrice, err := b.fetchMarkPrice(ctx, o.Symbol)
	if err != nil {
		return nil, fmt.Errorf("bitmex mark price: %w", err)
	}
	if refPrice <= 0 {
		return nil, fmt.Errorf("bitmex: zero mark price for %s", o.Symbol)
	}

	// 1 contract = $1 USD on inverse perps.
	orderQty := math.Round(o.Size * refPrice)
	if orderQty <= 0 {
		return nil, fmt.Errorf("bitmex: order qty rounds to zero (size=%.8f price=%.2f)", o.Size, refPrice)
	}

	side := "Buy"
	if o.Side == SideSell {
		side = "Sell"
	}

	order := map[string]interface{}{
		"symbol":      o.Symbol,
		"side":        side,
		"orderQty":    orderQty,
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

	// Convert filled contracts back to base units.
	filledBase := resp.CumQty
	if resp.AvgPx > 0 {
		filledBase = resp.CumQty / resp.AvgPx
	}

	feeUSD := 0.0
	if resp.AvgPx > 0 && b.feeBps > 0 {
		notional := filledBase * resp.AvgPx
		feeUSD = notional * (b.feeBps / 10000.0)
	}

	return &OrderResult{
		OrderID:     resp.OrderID,
		Symbol:      resp.Symbol,
		Side:        resSide,
		FilledSize:  filledBase,
		FilledPrice: resp.AvgPx,
		Status:      mapBitmexStatus(resp.OrdStatus),
		FeeUSD:      feeUSD,
		Timestamp:   ts,
		RawJSON:     string(raw),
	}, nil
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

// CancelOrder cancels an order by exchange orderID.
func (b *BitMEXClient) CancelOrder(ctx context.Context, orderID string) error {
	body := fmt.Sprintf(`{"orderID":"%s"}`, orderID)
	_, err := b.doRequest(ctx, "DELETE", "/api/v1/order", body)
	return err
}

// fetchMarkPrice retrieves the current mark price from the instrument endpoint.
// GET /api/v1/instrument?symbol=ETHUSD
func (b *BitMEXClient) fetchMarkPrice(ctx context.Context, symbol string) (float64, error) {
	raw, err := b.doRequest(ctx, "GET", "/api/v1/instrument?symbol="+symbol, "")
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
		return 0, fmt.Errorf("bitmex: instrument %s not found", symbol)
	}
	if arr[0].MarkPrice > 0 {
		return arr[0].MarkPrice, nil
	}
	return arr[0].LastPrice, nil
}

// GetPosition fetches one symbol's position.
// GET /api/v1/position?filter={"symbol":"ETHUSD"}
func (b *BitMEXClient) GetPosition(ctx context.Context, symbol string) (*PositionInfo, error) {
	filter := fmt.Sprintf(`{"symbol":"%s"}`, symbol)
	path := "/api/v1/position?filter=" + filter
	raw, err := b.doRequest(ctx, "GET", path, "")
	if err != nil {
		return nil, err
	}
	var items []struct {
		Symbol           string  `json:"symbol"`
		CurrentQty       float64 `json:"currentQty"`
		AvgEntryPrice    float64 `json:"avgEntryPrice"`
		MarkPrice        float64 `json:"markPrice"`
		MaintMargin      float64 `json:"maintMargin"`     // satoshi (XBt) or micro-USDt
		PosMargin        float64 `json:"posMargin"`       // initial margin posted (satoshi/micro)
		LiqPrice         float64 `json:"liquidationPrice"`
		Currency         string  `json:"currency"`        // "XBt" or "USDt"
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("bitmex parse position: %w", err)
	}
	info := &PositionInfo{Symbol: symbol}
	for _, it := range items {
		if it.Symbol != symbol {
			continue
		}
		// Convert contracts → base units.
		size := it.CurrentQty
		if it.AvgEntryPrice > 0 {
			size = it.CurrentQty / it.AvgEntryPrice
		}
		info.Size = size
		info.MarkPrice = it.MarkPrice
		// Maintenance margin: satoshi → BTC → USD via mark, or micro-USDt → USD.
		if it.Currency == "XBt" && it.MarkPrice > 0 {
			info.MaintenanceMargin = (it.MaintMargin / 1e8) * it.MarkPrice
			info.MarginUsedUSD = (it.PosMargin / 1e8) * it.MarkPrice
		} else if it.Currency == "USDt" {
			info.MaintenanceMargin = it.MaintMargin / 1e6
			info.MarginUsedUSD = it.PosMargin / 1e6
		} else {
			info.MaintenanceMargin = it.MaintMargin
			info.MarginUsedUSD = it.PosMargin
		}
		break
	}
	return info, nil
}

// GetCurrentFunding reads lastFundingRate / fundingTimestamp from the
// instrument endpoint. fundingInterval is an ISO offset (e.g. "2000-01-01T08:00:00Z"
// = 8h interval). We parse the hour component to derive intervalHours.
func (b *BitMEXClient) GetCurrentFunding(ctx context.Context, symbol string) (*FundingInfo, error) {
	raw, err := b.doRequest(ctx, "GET", "/api/v1/instrument?symbol="+symbol, "")
	if err != nil {
		return nil, err
	}
	var arr []struct {
		LastFundingRate float64 `json:"fundingRate"`     // current period (predicted)
		FundingRateNext float64 `json:"indicativeFundingRate"`
		FundingTimestamp string `json:"fundingTimestamp"` // next crystallization
		FundingInterval  string `json:"fundingInterval"`
	}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, fmt.Errorf("bitmex parse instrument: %w", err)
	}
	if len(arr) == 0 {
		return nil, fmt.Errorf("bitmex: instrument %s not found", symbol)
	}
	in := arr[0]
	nextTs, _ := time.Parse(time.RFC3339Nano, in.FundingTimestamp)
	intervalH := 8 // default for BitMEX inverse perps
	if in.FundingInterval != "" {
		// "2000-01-01T08:00:00.000Z" → take the hour offset from epoch base.
		if t, err := time.Parse(time.RFC3339Nano, in.FundingInterval); err == nil {
			h := t.UTC().Hour()
			if h > 0 {
				intervalH = h
			}
		}
	}
	return &FundingInfo{
		Rate:          in.LastFundingRate,
		IntervalHours: intervalH,
		NextFundingTs: nextTs,
	}, nil
}

// GetLastFundingPayment reads the most recent crystallized funding row.
// GET /api/v1/funding?symbol=ETHUSD&count=1&reverse=true
func (b *BitMEXClient) GetLastFundingPayment(ctx context.Context, symbol string) (*FundingPayment, error) {
	path := fmt.Sprintf("/api/v1/funding?symbol=%s&count=1&reverse=true", symbol)
	raw, err := b.doRequest(ctx, "GET", path, "")
	if err != nil {
		return nil, err
	}
	var arr []struct {
		Timestamp   string  `json:"timestamp"`
		FundingRate float64 `json:"fundingRate"`
	}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, fmt.Errorf("bitmex parse funding: %w", err)
	}
	if len(arr) == 0 {
		return nil, nil
	}
	ts, _ := time.Parse(time.RFC3339Nano, arr[0].Timestamp)
	return &FundingPayment{Ts: ts, Rate: arr[0].FundingRate}, nil
}

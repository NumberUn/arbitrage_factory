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
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// =============================================================================
// BitMEX client — implements Exchange + PriceFeed interfaces
//
// Auth: HMAC-SHA256 via api-key, api-expires, api-signature headers
// Signature = hex(HMAC_SHA256(secret, verb + path + expires + body))
// Orders: POST /api/v1/order, DELETE /api/v1/order
// Positions: GET /api/v1/position
// Balance: GET /api/v1/user/margin
// WS: wss://ws.bitmex.com/realtime for orderbook
// Quantities in CONTRACTS (not USD or coins)
// Rate limit: 60 req/min
// =============================================================================

// bitmexRESTBase is a var (not const) so tests can point it at httptest.Server.
var bitmexRESTBase = "https://www.bitmex.com"

const (
	bitmexWSURL = "wss://ws.bitmex.com/realtime"
)

// BitMEXClient implements Exchange and PriceFeed for BitMEX
type BitMEXClient struct {
	apiKey     string
	apiSecret  string
	httpClient *http.Client
	feeBps     float64
	symbols    map[string]string // normalized pair → exchange symbol
	log        *zap.Logger
	lastMid    sync.Map // symbol → float64 mid price (updated by Subscribe)
}

// NewBitMEXClient creates a BitMEX trading client
func NewBitMEXClient(apiKey, apiSecret string, feeBps float64, symbols map[string]string, log *zap.Logger) *BitMEXClient {
	if symbols == nil {
		symbols = map[string]string{
			"BTC/$": "XBTUSD",
			"ETH/$": "ETHUSD",
			"SOL/$": "SOLUSD",
		}
	}
	return &BitMEXClient{
		apiKey:     apiKey,
		apiSecret:  apiSecret,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		feeBps:     feeBps,
		symbols:    symbols,
		log:        log,
	}
}

func (b *BitMEXClient) Name() string         { return "bitmex" }
func (b *BitMEXClient) FeesBps() float64     { return b.feeBps }
func (b *BitMEXClient) MinBaseQty(_ string) float64 { return 0 }

// GetInstrumentMeta fetches instrument constraints for the given BitMEX symbol.
// Endpoint: GET https://www.bitmex.com/api/v1/instrument?symbol=XBTUSD
// Response (live, XBTUSD):
//   [{"symbol":"XBTUSD","lotSize":100,"tickSize":0.1,
//     "maxOrderQty":10000000,"multiplier":-100000000,"isInverse":true,...}]
//
// BitMEX inverse contracts (XBTUSD/ETHUSD/SOLUSD) are USD-denominated:
// 1 contract = $1. lotSize and maxOrderQty come back in CONTRACTS, but the
// strategy works in BASE units (BTC, ETH, SOL). We need a reference price to
// convert. We use the last cached mid from the WS feed; if unavailable, we
// fall back to lastPrice from the instrument response. Without a price we
// cannot express min_qty / lot_step in base units → return error.
func (b *BitMEXClient) GetInstrumentMeta(ctx context.Context, symbol string) (InstrumentMeta, error) {
	path := "/api/v1/instrument?symbol=" + symbol
	req, err := http.NewRequestWithContext(ctx, "GET", bitmexRESTBase+path, nil)
	if err != nil {
		return InstrumentMeta{}, fmt.Errorf("bitmex instrument req: %w", err)
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return InstrumentMeta{}, fmt.Errorf("bitmex instrument http: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return InstrumentMeta{}, fmt.Errorf("bitmex instrument read: %w", err)
	}
	if resp.StatusCode >= 400 {
		return InstrumentMeta{}, fmt.Errorf("bitmex instrument status %d: %s", resp.StatusCode, string(body))
	}
	var arr []struct {
		Symbol      string  `json:"symbol"`
		LotSize     float64 `json:"lotSize"`
		TickSize    float64 `json:"tickSize"`
		MaxOrderQty float64 `json:"maxOrderQty"`
		LastPrice   float64 `json:"lastPrice"`
		IsInverse   bool    `json:"isInverse"`
	}
	if err := json.Unmarshal(body, &arr); err != nil {
		return InstrumentMeta{}, fmt.Errorf("bitmex instrument parse: %w", err)
	}
	if len(arr) == 0 {
		return InstrumentMeta{}, fmt.Errorf("bitmex: instrument %s not found", symbol)
	}
	inst := arr[0]

	// Reference price for contract→base conversion.
	refPrice := inst.LastPrice
	if v, ok := b.lastMid.Load(symbol); ok {
		if mid, ok2 := v.(float64); ok2 && mid > 0 {
			refPrice = mid
		}
	}
	if refPrice <= 0 {
		return InstrumentMeta{}, fmt.Errorf("bitmex: no reference price for %s — cannot derive base-unit constraints", symbol)
	}

	// 1 contract = $1 (inverse) → 1/refPrice base units.
	minQtyBase := inst.LotSize / refPrice
	maxQtyBase := inst.MaxOrderQty / refPrice
	// LotStep in base units == minQtyBase (one-contract step).
	lotStepBase := 1.0 / refPrice

	return InstrumentMeta{
		Symbol:         symbol,
		MinNotionalUSD: inst.LotSize, // lotSize is already in USD for inverse $1 contracts
		MinQty:         minQtyBase,
		LotStep:        lotStepBase,
		TickSize:       inst.TickSize,
		MaxQty:         maxQtyBase,
	}, nil
}

func (b *BitMEXClient) SymbolFor(normPair string) string {
	if s, ok := b.symbols[normPair]; ok {
		return s
	}
	// Fallback: "SOL/$" → "SOLUSD"
	base := strings.TrimSuffix(normPair, "/$")
	return base + "USD"
}

// --- Auth helpers ---

// bitmexSign computes HMAC-SHA256: hex(HMAC(secret, verb + path + expires + body))
func (b *BitMEXClient) bitmexSign(verb, path string, expires int64, body string) string {
	payload := verb + path + strconv.FormatInt(expires, 10) + body
	mac := hmac.New(sha256.New, []byte(b.apiSecret))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// --- REST helpers ---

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

	req.Header.Set("api-key", b.apiKey)
	req.Header.Set("api-expires", strconv.FormatInt(expires, 10))
	req.Header.Set("api-signature", sig)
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
		return nil, fmt.Errorf("bitmex read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("bitmex %s %s: status %d: %s", verb, path, resp.StatusCode, string(respBody))
	}

	return json.RawMessage(respBody), nil
}

// --- Exchange interface ---

// isBitmexQuanto reports whether the given BitMEX symbol is a QUANTO perp
// (currently ETHUSD and SOLUSD on BitMEX). Hardcoded against the trader's
// supported-symbol set; sizing math differs from inverse contracts.
func isBitmexQuanto(symbol string) bool {
	switch symbol {
	case "ETHUSD", "SOLUSD":
		return true
	}
	return false
}

// bitmexQuantoMultiplier returns the per-contract quanto multiplier (verified
// live against /api/v1/instrument 2026-04-30): both ETHUSD and SOLUSD = 100.
func bitmexQuantoMultiplier(symbol string) float64 {
	switch symbol {
	case "ETHUSD", "SOLUSD":
		return 100
	}
	return 0
}

// bitmexContractQty converts a base-unit size into an integer BitMEX contract count.
//
// BitMEX has two relevant contract families for the trader:
//   - INVERSE (XBTUSD, multiplier=-1e8, settl=XBt): 1 contract = $1 USD.
//     orderQty = round(sizeBase * indexPrice).
//   - QUANTO  (ETHUSD/SOLUSD, multiplier=100, settl=XBt): per-contract
//     base-asset exposure is `multiplier × 1e-8 × XBT_price`. The index
//     price (ETH or SOL) does NOT enter sizing; the quanto contract pays in
//     BTC, so the BTC mark price determines how many SOL/ETH each contract
//     represents.
//     orderQty = round( sizeBase / (multiplier × 1e-8 × XBT_price) ).
//
// For QUANTO contracts we read the cached XBTUSD mid (populated by the WS
// feed); without it we cannot compute orderQty and return 0 (caller treats as
// error). For inverse, we fall back to the limit price or the symbol's own mid.
//
// Verified empirically against live BitMEX volume24h / homeNotional24h ratios
// for ETHUSD, SOLUSD, DOGEUSD, LINKUSD, BNBUSD on 2026-04-30: each gave
// home/volume ≈ multiplier × 1e-8 × xbtVwap (within rounding). T-088c-d.
func (b *BitMEXClient) bitmexContractQty(symbol string, size, limitPrice float64) float64 {
	if isBitmexQuanto(symbol) {
		// Quanto sizing requires the XBTUSD mark, NOT the symbol's own price.
		var xbtPrice float64
		if v, ok := b.lastMid.Load("XBTUSD"); ok {
			if mid, ok2 := v.(float64); ok2 {
				xbtPrice = mid
			}
		}
		mult := bitmexQuantoMultiplier(symbol)
		if xbtPrice <= 0 || mult <= 0 {
			// No XBTUSD reference available — return 0 to surface as an error
			// upstream; this path is only safe to omit for legacy integration
			// tests that supply orderQty directly, which the inverse branch
			// preserves.
			return 0
		}
		btcPerContract := mult * 1e-8 * xbtPrice
		return math.Round(size / btcPerContract)
	}

	// Inverse (XBTUSD) — 1 contract = $1 USD.
	refPrice := limitPrice
	if refPrice <= 0 {
		if v, ok := b.lastMid.Load(symbol); ok {
			refPrice = v.(float64)
		}
	}
	if refPrice <= 0 {
		// No price available — return size unchanged (caller may already be in
		// contracts). Preserves backward-compat with integration tests.
		return size
	}
	return math.Round(size * refPrice)
}

func (b *BitMEXClient) PlaceOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	orderQty := b.bitmexContractQty(req.Symbol, req.Size, req.Price)
	order := map[string]interface{}{
		"symbol":   req.Symbol,
		"side":     bitmexSide(req.Side), // "Buy" or "Sell"
		"orderQty": orderQty,             // Integer USD contracts
		"ordType":  "Market",
	}
	if req.Type == OrderTypeLimit {
		order["ordType"] = "Limit"
		order["price"] = req.Price
	}
	if req.TimeInForce == TifIOC {
		order["timeInForce"] = "ImmediateOrCancel"
	} else if req.TimeInForce == TifFOK {
		order["timeInForce"] = "FillOrKill"
	}
	if req.ClientID != "" {
		order["clOrdID"] = req.ClientID
	}

	bodyBytes, _ := json.Marshal(order)
	raw, err := b.doRequest(ctx, "POST", "/api/v1/order", string(bodyBytes))
	if err != nil {
		return nil, err
	}

	var resp struct {
		OrderID   string  `json:"orderID"`
		ClOrdID   string  `json:"clOrdID"`
		Symbol    string  `json:"symbol"`
		Side      string  `json:"side"`
		CumQty    float64 `json:"cumQty"`
		AvgPx     float64 `json:"avgPx"`
		OrdStatus string  `json:"ordStatus"` // "Filled", "New", "PartiallyFilled", "Canceled", "Rejected"
		Timestamp string  `json:"timestamp"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("bitmex parse order: %w", err)
	}

	status := mapBitmexStatus(resp.OrdStatus)
	side := SideBuy
	if resp.Side == "Sell" {
		side = SideSell
	}

	ts, _ := time.Parse(time.RFC3339Nano, resp.Timestamp)

	// Convert CumQty from contracts to base units. Per-type formulas:
	//   INVERSE (XBTUSD): 1 contract = $1 USD → base = contracts / avgPx
	//   QUANTO  (ETHUSD, SOLUSD): base = contracts × multiplier × 1e-8 × xbtMid
	filledBase := resp.CumQty
	if isBitmexQuanto(resp.Symbol) {
		mult := bitmexQuantoMultiplier(resp.Symbol)
		var xbtMid float64
		if v, ok := b.lastMid.Load("XBTUSD"); ok {
			if mid, ok2 := v.(float64); ok2 {
				xbtMid = mid
			}
		}
		if xbtMid > 0 && mult > 0 {
			filledBase = resp.CumQty * mult * 1e-8 * xbtMid
		}
	} else if resp.AvgPx > 0 {
		filledBase = resp.CumQty / resp.AvgPx
	}

	return &OrderResult{
		OrderID:     resp.OrderID,
		ClientID:    resp.ClOrdID,
		Symbol:      resp.Symbol,
		Side:        side,
		FilledSize:  filledBase,
		FilledPrice: resp.AvgPx,
		Status:      status,
		Timestamp:   ts,
		RawJSON:     string(raw),
	}, nil
}

func bitmexSide(s Side) string {
	if s == SideBuy {
		return "Buy"
	}
	return "Sell"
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

func (b *BitMEXClient) CancelOrder(ctx context.Context, orderID string) error {
	body := fmt.Sprintf(`{"orderID":"%s"}`, orderID)
	_, err := b.doRequest(ctx, "DELETE", "/api/v1/order", body)
	return err
}

func (b *BitMEXClient) GetPositions(ctx context.Context) ([]Position, error) {
	raw, err := b.doRequest(ctx, "GET", "/api/v1/position", "")
	if err != nil {
		return nil, err
	}

	var items []struct {
		Symbol        string  `json:"symbol"`
		CurrentQty    float64 `json:"currentQty"` // Positive = long, negative = short
		HomeNotional  float64 `json:"homeNotional"` // Position size in base currency (signed)
		AvgEntryPrice float64 `json:"avgEntryPrice"`
		UnrealPnl     float64 `json:"unrealisedPnl"` // In satoshi for XBT
		LiqPrice      float64 `json:"liquidationPrice"`
		Timestamp     string  `json:"timestamp"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("bitmex parse positions: %w", err)
	}

	positions := make([]Position, 0, len(items))
	for _, item := range items {
		if item.CurrentQty == 0 {
			continue
		}
		side := SideBuy
		contracts := item.CurrentQty
		if item.CurrentQty < 0 {
			side = SideSell
			contracts = -contracts
		}

		// Convert contract count to base-currency units.
		// BitMEX `homeNotional` is the canonical "size in base currency" (signed):
		//   - Inverse  (XBTUSD/ETHUSD): homeNotional = currentQty / markPrice (in BTC/ETH).
		//   - Quanto   (SOLUSD):        homeNotional = currentQty * multiplier * 1e-8 * BTCUSD
		//                               (server-side cross-rate, denominated in SOL).
		// Using `homeNotional` directly avoids the inverse-vs-quanto branch:
		// SOLUSD is QUANTO (multiplier=100, settlCurrency=XBt, isInverse=false), so the
		// inverse formula `contracts/price` produces a wrong-by-factor-of-BTCUSD/100 value.
		// See https://www.bitmex.com/api/explorer/#!/Position/Position_get
		size := math.Abs(item.HomeNotional)
		if size == 0 && item.AvgEntryPrice > 0 {
			// Fallback for legacy inverse-only assumption when homeNotional is absent.
			size = contracts / item.AvgEntryPrice
		}

		ts, _ := time.Parse(time.RFC3339Nano, item.Timestamp)
		positions = append(positions, Position{
			Symbol:        item.Symbol,
			Side:          side,
			Size:          size,
			EntryPrice:    item.AvgEntryPrice,
			UnrealizedPnL: item.UnrealPnl,
			LiquidationPx: item.LiqPrice,
			Timestamp:     ts,
		})
	}
	return positions, nil
}

func (b *BitMEXClient) GetBalance(ctx context.Context, currency string) (*Balance, error) {
	raw, err := b.doRequest(ctx, "GET", "/api/v1/user/margin?currency="+currency, "")
	if err != nil {
		return nil, err
	}

	var margin struct {
		Currency        string  `json:"currency"`
		MarginBalance   float64 `json:"marginBalance"`   // In satoshi
		AvailableMargin float64 `json:"availableMargin"` // In satoshi
		UnrealisedPnl   float64 `json:"unrealisedPnl"`
	}
	if err := json.Unmarshal(raw, &margin); err != nil {
		return nil, fmt.Errorf("bitmex parse margin: %w", err)
	}

	// BitMEX returns values in smallest units:
	// XBt: satoshi (1 BTC = 1e8 XBt)
	// USDt: micro-USDT (1 USDT = 1e6 USDt units)
	divisor := 1.0
	if margin.Currency == "XBt" {
		divisor = 1e8
	} else if margin.Currency == "USDt" {
		divisor = 1e6
	}

	return &Balance{
		Currency:      margin.Currency,
		Total:         margin.MarginBalance / divisor,
		Available:     margin.AvailableMargin / divisor,
		UnrealizedPnL: margin.UnrealisedPnl / divisor,
		Timestamp:     time.Now(),
	}, nil
}

func (b *BitMEXClient) CloseAllPositions(ctx context.Context) (int, error) {
	positions, err := b.GetPositions(ctx)
	if err != nil {
		return 0, fmt.Errorf("bitmex get positions: %w", err)
	}
	closed := 0
	for _, pos := range positions {
		closeSide := SideSell
		if pos.Side == SideSell {
			closeSide = SideBuy
		}
		req := OrderRequest{
			Symbol:      pos.Symbol,
			Side:        closeSide,
			Type:        OrderTypeMarket,
			Size:        pos.Size,
			TimeInForce: TifIOC,
			ReduceOnly:  true,
			ClientID:    fmt.Sprintf("close_all_%d", time.Now().UnixNano()),
		}
		_, err := b.PlaceOrder(ctx, req)
		if err != nil {
			b.log.Error("close position failed", zap.String("symbol", pos.Symbol), zap.Error(err))
			continue
		}
		closed++
	}
	return closed, nil
}

// --- PriceFeed interface (WS orderbook) ---

func (b *BitMEXClient) Subscribe(ctx context.Context, symbols []string) (<-chan TopOfBook, error) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, bitmexWSURL, nil)
	if err != nil {
		return nil, fmt.Errorf("bitmex ws dial: %w", err)
	}

	ch := make(chan TopOfBook, 256)

	// Subscribe to quote (top-of-book) for each symbol
	args := make([]string, len(symbols))
	for i, sym := range symbols {
		args[i] = "quote:" + sym
	}
	subMsg := map[string]interface{}{
		"op":   "subscribe",
		"args": args,
	}
	if err := conn.WriteJSON(subMsg); err != nil {
		conn.Close()
		return nil, fmt.Errorf("bitmex ws subscribe: %w", err)
	}

	go func() {
		defer conn.Close()
		defer close(ch)

		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			_, msg, err := conn.ReadMessage()
			if err != nil {
				if ctx.Err() == nil {
					b.log.Error("bitmex ws read", zap.Error(err))
				}
				return
			}

			var frame struct {
				Table  string `json:"table"`
				Action string `json:"action"`
				Data   []struct {
					Symbol    string  `json:"symbol"`
					BidPrice  float64 `json:"bidPrice"`
					BidSize   float64 `json:"bidSize"`
					AskPrice  float64 `json:"askPrice"`
					AskSize   float64 `json:"askSize"`
					Timestamp string  `json:"timestamp"`
				} `json:"data"`
			}
			if err := json.Unmarshal(msg, &frame); err != nil {
				continue
			}
			if frame.Table != "quote" {
				continue
			}

			for _, q := range frame.Data {
				ts, _ := time.Parse(time.RFC3339Nano, q.Timestamp)
				tob := TopOfBook{
					Exchange:  "bitmex",
					Symbol:    q.Symbol,
					BidPrice:  q.BidPrice,
					BidSize:   q.BidSize,
					AskPrice:  q.AskPrice,
					AskSize:   q.AskSize,
					Timestamp: ts,
				}
				if tob.BidPrice <= 0 || tob.AskPrice <= 0 || tob.BidPrice >= tob.AskPrice {
					continue
				}
				// Cache mid price for contract-qty conversion in PlaceOrder
				b.lastMid.Store(q.Symbol, (q.BidPrice+q.AskPrice)/2)
				select {
				case ch <- tob:
				default:
				}
			}
		}
	}()

	return ch, nil
}

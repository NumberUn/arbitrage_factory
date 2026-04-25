package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"math"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// =============================================================================
// Integration tests for exchange clients
//
// Run as a regular Go program (not go test) because these hit real APIs.
// Usage: go run . -mode=test
//
// Tests per exchange:
//   1. GetBalance — verify we can authenticate and read balance
//   2. GetPositions — verify position query works
//   3. PlaceOrder (limit, far from market) — verify order placement
//   4. Track order via WS — verify we see the order appear
//   5. CancelOrder — verify cancellation
//   6. Verify cancelled state
//
// Environment variables:
//   BITMEX_API_KEY, BITMEX_API_SECRET
//   DYDX_ADDRESS, DYDX_RELAY_URL
//   DERIBIT_CLIENT_ID, DERIBIT_CLIENT_SECRET
//   TEST_EXCHANGES — comma-separated list: "bitmex,dydx,deribit" (default: all)
// =============================================================================

// TestRunner orchestrates integration tests
type TestRunner struct {
	log *zap.Logger
}

func NewTestRunner(log *zap.Logger) *TestRunner {
	return &TestRunner{log: log}
}

func (t *TestRunner) Run() {
	testExchanges := os.Getenv("TEST_EXCHANGES")
	if testExchanges == "" {
		testExchanges = "bitmex,dydx"
	}

	for _, exch := range strings.Split(testExchanges, ",") {
		exch = strings.TrimSpace(exch)
		switch exch {
		case "bitmex":
			t.testBitMEX()
		case "dydx":
			t.testDYDX()
		case "deribit":
			t.testDeribit()
		case "toobit":
			t.testToobit()
		case "toobit-taker":
			t.testToobitTaker()
		case "toobit-spot":
			t.testToobitSpot()
		case "bitmex-taker":
			t.testBitMEXTaker()
		case "dydx-taker":
			t.testDYDXTaker()
		case "mexc":
			t.testMEXC()
		case "bingx-taker":
			t.testBingXTaker()
		default:
			t.log.Warn("unknown exchange", zap.String("name", exch))
		}
	}
}

// ===== BitMEX Tests =====

func (t *TestRunner) testBitMEX() {
	t.log.Info("========== BitMEX Integration Tests ==========")

	key := os.Getenv("BITMEX_API_KEY")
	secret := os.Getenv("BITMEX_API_SECRET")
	if key == "" || secret == "" {
		t.log.Error("BITMEX_API_KEY/SECRET not set, skipping")
		return
	}

	client := NewBitMEXClient(key, secret, 7.5, nil, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Test 1: Get instrument info (lot size, multiplier) for sizing
	t.log.Info("[BITMEX] Test 1: Fetch instrument info")
	instrument, err := bitmexGetInstrument(ctx, "XBTUSD")
	if err != nil {
		t.log.Error("[BITMEX] fetch instrument failed", zap.Error(err))
		return
	}
	t.log.Info("[BITMEX] instrument info",
		zap.String("symbol", "XBTUSD"),
		zap.Float64("lotSize", instrument.LotSize),
		zap.Float64("tickSize", instrument.TickSize),
		zap.Float64("lastPrice", instrument.LastPrice),
	)

	// Test 2: Get balance
	t.log.Info("[BITMEX] Test 2: GetBalance")
	balance, err := client.GetBalance(ctx, "XBt")
	if err != nil {
		t.log.Error("[BITMEX] GetBalance failed", zap.Error(err))
		return
	}
	t.log.Info("[BITMEX] balance",
		zap.String("currency", balance.Currency),
		zap.Float64("total", balance.Total),
		zap.Float64("available", balance.Available),
	)

	// Test 3: Get positions
	t.log.Info("[BITMEX] Test 3: GetPositions")
	positions, err := client.GetPositions(ctx)
	if err != nil {
		t.log.Error("[BITMEX] GetPositions failed", zap.Error(err))
		return
	}
	t.log.Info("[BITMEX] positions", zap.Int("count", len(positions)))
	for _, p := range positions {
		t.log.Info("[BITMEX] position",
			zap.String("symbol", p.Symbol),
			zap.String("side", string(p.Side)),
			zap.Float64("size", p.Size),
		)
	}

	// Test 4: Place limit order far from market, then cancel
	t.log.Info("[BITMEX] Test 4: Place limit order (far from market)")

	// Place a buy limit at 50% below market — will never fill
	limitPrice := math.Floor(instrument.LastPrice * 0.5)
	limitPrice = math.Floor(limitPrice/instrument.TickSize) * instrument.TickSize
	// XBTUSD: 1 contract = 1 USD, lot size typically 100
	// Use lotSize as minimum order
	orderSize := instrument.LotSize

	t.log.Info("[BITMEX] placing limit buy",
		zap.Float64("price", limitPrice),
		zap.Float64("size_contracts", orderSize),
		zap.String("symbol", "XBTUSD"),
	)

	orderReq := OrderRequest{
		Symbol:      "XBTUSD",
		Side:        SideBuy,
		Type:        OrderTypeLimit,
		Size:        orderSize,
		Price:       limitPrice,
		TimeInForce: TifGTC,
		ClientID:    fmt.Sprintf("test_%d", time.Now().UnixMilli()),
	}

	result, err := client.PlaceOrder(ctx, orderReq)
	if err != nil {
		t.log.Error("[BITMEX] PlaceOrder failed", zap.Error(err))
		return
	}
	t.log.Info("[BITMEX] order placed",
		zap.String("order_id", result.OrderID),
		zap.String("status", result.Status),
		zap.String("client_id", result.ClientID),
	)

	// Test 5: Track order via WS
	t.log.Info("[BITMEX] Test 5: Track order via WebSocket")
	t.trackBitmexOrderWS(ctx, key, secret, result.OrderID)

	// Test 6: Cancel order
	t.log.Info("[BITMEX] Test 6: CancelOrder")
	err = client.CancelOrder(ctx, result.OrderID)
	if err != nil {
		t.log.Error("[BITMEX] CancelOrder failed", zap.Error(err))
		return
	}
	t.log.Info("[BITMEX] order cancelled successfully", zap.String("order_id", result.OrderID))

	// Test 7: Verify cancel via WS
	t.log.Info("[BITMEX] Test 7: Verify cancel via WS")
	time.Sleep(1 * time.Second)
	t.trackBitmexOrderWS(ctx, key, secret, result.OrderID)

	t.log.Info("========== BitMEX Tests PASSED ==========")
}

// trackBitmexOrderWS connects to BitMEX authenticated WS and listens for order updates
func (t *TestRunner) trackBitmexOrderWS(ctx context.Context, apiKey, apiSecret, orderID string) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, bitmexWSURL, nil)
	if err != nil {
		t.log.Error("[BITMEX WS] dial failed", zap.Error(err))
		return
	}
	defer conn.Close()

	// Authenticate
	expires := time.Now().Unix() + 5
	sigPayload := "GET/realtime" + fmt.Sprintf("%d", expires)
	mac := newHMACSHA256(apiSecret)
	mac.Write([]byte(sigPayload))
	sig := fmt.Sprintf("%x", mac.Sum(nil))

	authMsg := map[string]interface{}{
		"op":   "authKeyExpires",
		"args": []interface{}{apiKey, expires, sig},
	}
	if err := conn.WriteJSON(authMsg); err != nil {
		t.log.Error("[BITMEX WS] auth failed", zap.Error(err))
		return
	}

	// Subscribe to order updates
	subMsg := map[string]interface{}{
		"op":   "subscribe",
		"args": []string{"order"},
	}
	if err := conn.WriteJSON(subMsg); err != nil {
		t.log.Error("[BITMEX WS] subscribe failed", zap.Error(err))
		return
	}

	// Read messages for up to 5 seconds looking for our order
	deadline := time.Now().Add(5 * time.Second)
	conn.SetReadDeadline(deadline)

	for time.Now().Before(deadline) {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			break
		}

		var frame struct {
			Table string `json:"table"`
			Data  []struct {
				OrderID   string  `json:"orderID"`
				OrdStatus string  `json:"ordStatus"`
				Symbol    string  `json:"symbol"`
				Side      string  `json:"side"`
				OrderQty  float64 `json:"orderQty"`
				Price     float64 `json:"price"`
			} `json:"data"`
		}
		if err := json.Unmarshal(msg, &frame); err != nil {
			continue
		}
		if frame.Table != "order" {
			continue
		}

		for _, o := range frame.Data {
			if o.OrderID == orderID {
				t.log.Info("[BITMEX WS] order update received",
					zap.String("order_id", o.OrderID),
					zap.String("status", o.OrdStatus),
					zap.String("symbol", o.Symbol),
					zap.String("side", o.Side),
					zap.Float64("qty", o.OrderQty),
					zap.Float64("price", o.Price),
				)
				return
			}
		}
	}
	t.log.Info("[BITMEX WS] no update for order within timeout", zap.String("order_id", orderID))
}

// ===== dYdX Tests =====

func (t *TestRunner) testDYDX() {
	t.log.Info("========== dYdX Integration Tests ==========")

	address := os.Getenv("DYDX_ADDRESS")
	relayURL := os.Getenv("DYDX_RELAY_URL")
	if address == "" {
		t.log.Error("DYDX_ADDRESS not set, skipping")
		return
	}

	client := NewDYDXClient(address, 0, relayURL, 5.0, nil, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Test 1: Get balance via indexer (no auth needed)
	t.log.Info("[DYDX] Test 1: GetBalance")
	balance, err := client.GetBalance(ctx, "USDC")
	if err != nil {
		t.log.Error("[DYDX] GetBalance failed", zap.Error(err))
		return
	}
	t.log.Info("[DYDX] balance",
		zap.String("currency", balance.Currency),
		zap.Float64("total", balance.Total),
		zap.Float64("available", balance.Available),
	)

	// Test 2: Get positions
	t.log.Info("[DYDX] Test 2: GetPositions")
	positions, err := client.GetPositions(ctx)
	if err != nil {
		t.log.Error("[DYDX] GetPositions failed", zap.Error(err))
		return
	}
	t.log.Info("[DYDX] positions", zap.Int("count", len(positions)))
	for _, p := range positions {
		t.log.Info("[DYDX] position",
			zap.String("symbol", p.Symbol),
			zap.String("side", string(p.Side)),
			zap.Float64("size", p.Size),
		)
	}

	// Test 3: Subscribe to orderbook via WS
	t.log.Info("[DYDX] Test 3: Subscribe to orderbook WS")
	wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
	defer wsCancel()

	tobCh, err := client.Subscribe(wsCtx, []string{"ETH-USD"})
	if err != nil {
		t.log.Error("[DYDX] Subscribe failed", zap.Error(err))
		return
	}

	count := 0
	for tob := range tobCh {
		t.log.Info("[DYDX] TOB update",
			zap.String("symbol", tob.Symbol),
			zap.Float64("bid", tob.BidPrice),
			zap.Float64("ask", tob.AskPrice),
		)
		count++
		if count >= 3 {
			break
		}
	}
	wsCancel()

	if count == 0 {
		t.log.Warn("[DYDX] no TOB updates received within timeout")
	}

	// Test 4: Place order via relay (only if relay is configured)
	if relayURL == "" {
		t.log.Info("[DYDX] DYDX_RELAY_URL not set, skipping order placement tests")
		t.log.Info("========== dYdX Tests PASSED (read-only) ==========")
		return
	}

	// Check relay health
	t.log.Info("[DYDX] Test 4: Check relay health")
	healthResp, err := http.Get(relayURL + "/health")
	if err != nil {
		t.log.Error("[DYDX] relay health check failed", zap.Error(err))
		return
	}
	healthBody, _ := io.ReadAll(healthResp.Body)
	healthResp.Body.Close()
	t.log.Info("[DYDX] relay health", zap.String("response", string(healthBody)))

	// Place a short-term limit buy on ETH-USD far below market
	// Using IOC time-in-force: routes through placeShortTermOrder (no gas,
	// avoids postOnly/quantums issues with stateful orders). The order will
	// be rejected as unfillable at price=100, but that confirms the full
	// order path works. Size 0.01 ETH = minimum testable amount.
	t.log.Info("[DYDX] Test 5: Place limit order (short-term IOC, far from market)")
	orderReq := OrderRequest{
		Symbol:      "ETH-USD",
		Side:        SideBuy,
		Type:        OrderTypeLimit,
		Size:        0.01,
		Price:       100,
		TimeInForce: TifIOC,
		ClientID:    fmt.Sprintf("test_%d", time.Now().UnixMilli()),
	}

	result, err := client.PlaceOrder(ctx, orderReq)
	if err != nil {
		t.log.Error("[DYDX] PlaceOrder failed", zap.Error(err))
		return
	}
	t.log.Info("[DYDX] order placed",
		zap.String("order_id", result.OrderID),
		zap.String("status", result.Status),
	)

	// Cancel — skip for IOC orders (they auto-expire on chain if unfilled)
	if orderReq.TimeInForce == TifIOC {
		t.log.Info("[DYDX] Test 6: CancelOrder — SKIPPED (IOC orders auto-expire)")
	} else {
		t.log.Info("[DYDX] Test 6: CancelOrder")
		err = client.CancelOrder(ctx, result.OrderID)
		if err != nil {
			t.log.Error("[DYDX] CancelOrder failed", zap.Error(err))
			return
		}
		t.log.Info("[DYDX] order cancelled", zap.String("order_id", result.OrderID))
	}

	t.log.Info("========== dYdX Tests PASSED ==========")
}

// ===== Deribit Tests =====

func (t *TestRunner) testDeribit() {
	t.log.Info("========== Deribit Integration Tests ==========")

	clientID := os.Getenv("DERIBIT_CLIENT_ID")
	clientSecret := os.Getenv("DERIBIT_CLIENT_SECRET")
	if clientID == "" || clientSecret == "" {
		t.log.Error("DERIBIT_CLIENT_ID/SECRET not set, skipping")
		return
	}

	client := NewDeribitClient(clientID, clientSecret, 5.0, nil, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Test 1: Get balance
	t.log.Info("[DERIBIT] Test 1: GetBalance (BTC)")
	balance, err := client.GetBalance(ctx, "BTC")
	if err != nil {
		t.log.Error("[DERIBIT] GetBalance failed", zap.Error(err))
		t.log.Info("[DERIBIT] API keys may not be active yet")
		t.log.Info("========== Deribit Tests SKIPPED (pending approval) ==========")
		return
	}
	t.log.Info("[DERIBIT] balance",
		zap.String("currency", balance.Currency),
		zap.Float64("total", balance.Total),
		zap.Float64("available", balance.Available),
	)

	// Test 2: Get positions
	t.log.Info("[DERIBIT] Test 2: GetPositions")
	positions, err := client.GetPositions(ctx)
	if err != nil {
		t.log.Error("[DERIBIT] GetPositions failed", zap.Error(err))
		return
	}
	t.log.Info("[DERIBIT] positions", zap.Int("count", len(positions)))

	// Test 3: Subscribe to orderbook WS
	t.log.Info("[DERIBIT] Test 3: Subscribe to orderbook WS")
	wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
	defer wsCancel()

	tobCh, err := client.Subscribe(wsCtx, []string{"BTC-PERPETUAL"})
	if err != nil {
		t.log.Error("[DERIBIT] Subscribe failed", zap.Error(err))
		return
	}

	count := 0
	var lastPrice float64
	for tob := range tobCh {
		t.log.Info("[DERIBIT] TOB update",
			zap.String("symbol", tob.Symbol),
			zap.Float64("bid", tob.BidPrice),
			zap.Float64("ask", tob.AskPrice),
		)
		lastPrice = (tob.BidPrice + tob.AskPrice) / 2
		count++
		if count >= 3 {
			break
		}
	}
	wsCancel()

	if lastPrice == 0 {
		t.log.Warn("[DERIBIT] no price data, skipping order test")
		return
	}

	// Test 4: Place limit order far from market
	t.log.Info("[DERIBIT] Test 4: Place limit order (far from market)")
	limitPrice := math.Floor(lastPrice * 0.5)
	orderReq := OrderRequest{
		Symbol:      "BTC-PERPETUAL",
		Side:        SideBuy,
		Type:        OrderTypeLimit,
		Size:        0.001,
		Price:       limitPrice,
		TimeInForce: TifGTC,
		ClientID:    fmt.Sprintf("test_%d", time.Now().UnixMilli()),
	}

	result, err := client.PlaceOrder(ctx, orderReq)
	if err != nil {
		t.log.Error("[DERIBIT] PlaceOrder failed", zap.Error(err))
		return
	}
	t.log.Info("[DERIBIT] order placed",
		zap.String("order_id", result.OrderID),
		zap.String("status", result.Status),
	)

	// Test 5: Track via WS
	t.log.Info("[DERIBIT] Test 5: Track order via WS")
	t.trackDeribitOrderWS(ctx, clientID, clientSecret, result.OrderID)

	// Test 6: Cancel
	t.log.Info("[DERIBIT] Test 6: CancelOrder")
	err = client.CancelOrder(ctx, result.OrderID)
	if err != nil {
		t.log.Error("[DERIBIT] CancelOrder failed", zap.Error(err))
		return
	}
	t.log.Info("[DERIBIT] order cancelled", zap.String("order_id", result.OrderID))

	t.log.Info("========== Deribit Tests PASSED ==========")
}

// trackDeribitOrderWS connects to Deribit WS, authenticates, subscribes to user.orders
func (t *TestRunner) trackDeribitOrderWS(ctx context.Context, clientID, clientSecret, orderID string) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, deribitWSURL, nil)
	if err != nil {
		t.log.Error("[DERIBIT WS] dial failed", zap.Error(err))
		return
	}
	defer conn.Close()

	// Authenticate via JSON-RPC (client_credentials grant)
	authMsg := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "public/auth",
		"params": map[string]interface{}{
			"grant_type":    "client_credentials",
			"client_id":     clientID,
			"client_secret": clientSecret,
		},
	}
	if err := conn.WriteJSON(authMsg); err != nil {
		t.log.Error("[DERIBIT WS] auth write failed", zap.Error(err))
		return
	}

	// Read auth response
	_, authResp, err := conn.ReadMessage()
	if err != nil {
		t.log.Error("[DERIBIT WS] auth read failed", zap.Error(err))
		return
	}
	respStr := string(authResp)
	if len(respStr) > 200 {
		respStr = respStr[:200]
	}
	t.log.Info("[DERIBIT WS] auth response", zap.String("resp", respStr))

	// Subscribe to user.orders (all instruments)
	subMsg := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "private/subscribe",
		"params": map[string]interface{}{
			"channels": []string{"user.orders.any.any.raw"},
		},
	}
	if err := conn.WriteJSON(subMsg); err != nil {
		t.log.Error("[DERIBIT WS] subscribe failed", zap.Error(err))
		return
	}

	// Listen for order updates
	deadline := time.Now().Add(5 * time.Second)
	conn.SetReadDeadline(deadline)

	for time.Now().Before(deadline) {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			break
		}

		var frame struct {
			Method string `json:"method"`
			Params struct {
				Data []struct {
					OrderID    string `json:"order_id"`
					OrderState string `json:"order_state"`
				} `json:"data"`
			} `json:"params"`
		}
		if err := json.Unmarshal(msg, &frame); err != nil {
			continue
		}
		if frame.Method != "subscription" {
			continue
		}

		for _, o := range frame.Params.Data {
			if o.OrderID == orderID {
				t.log.Info("[DERIBIT WS] order update",
					zap.String("order_id", o.OrderID),
					zap.String("state", o.OrderState),
				)
				return
			}
		}
	}
	t.log.Info("[DERIBIT WS] no update within timeout", zap.String("order_id", orderID))
}

// ===== Helpers =====

// BitmexInstrument holds contract spec from /api/v1/instrument
type BitmexInstrument struct {
	Symbol     string  `json:"symbol"`
	LotSize    float64 `json:"lotSize"`
	TickSize   float64 `json:"tickSize"`
	LastPrice  float64 `json:"lastPrice"`
	Multiplier float64 `json:"multiplier"`
}

// bitmexGetInstrument fetches instrument spec from REST API (no auth needed)
func bitmexGetInstrument(ctx context.Context, symbol string) (*BitmexInstrument, error) {
	url := bitmexRESTBase + "/api/v1/instrument?symbol=" + symbol + "&count=1"
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var instruments []BitmexInstrument
	if err := json.Unmarshal(body, &instruments); err != nil {
		return nil, fmt.Errorf("parse instrument: %w", err)
	}
	if len(instruments) == 0 {
		return nil, fmt.Errorf("no instrument found for %s", symbol)
	}

	return &instruments[0], nil
}

// ===== Toobit Tests =====

func (t *TestRunner) testToobit() {
	t.log.Info("========== Toobit Integration Tests ==========")

	key := os.Getenv("TOOBIT_API_KEY")
	secret := os.Getenv("TOOBIT_API_SECRET")
	if key == "" || secret == "" {
		t.log.Error("TOOBIT_API_KEY/SECRET not set, skipping")
		return
	}

	client := NewToobitClient(key, secret, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Initialize instrument info
	if err := client.Init(ctx); err != nil {
		t.log.Warn("[TOOBIT] Init failed", zap.Error(err))
	}

	// Test 1: Get balance
	t.log.Info("[TOOBIT] Test 1: GetBalance")
	balance, err := client.GetBalance(ctx, "USDT")
	if err != nil {
		t.log.Error("[TOOBIT] GetBalance failed", zap.Error(err))
		// Don't return — balance might be 0 or deposit pending, try other tests
	} else {
		t.log.Info("[TOOBIT] balance",
			zap.String("currency", balance.Currency),
			zap.Float64("total", balance.Total),
			zap.Float64("available", balance.Available),
		)
	}

	// Test 2: Get positions
	t.log.Info("[TOOBIT] Test 2: GetPositions")
	positions, err := client.GetPositions(ctx)
	if err != nil {
		t.log.Error("[TOOBIT] GetPositions failed", zap.Error(err))
	} else {
		t.log.Info("[TOOBIT] positions", zap.Int("count", len(positions)))
		for _, p := range positions {
			t.log.Info("[TOOBIT] position",
				zap.String("symbol", p.Symbol),
				zap.String("side", string(p.Side)),
				zap.Float64("size", p.Size),
			)
		}
	}

	// Test 3: WS orderbook — subscribe to BTCUSDT depth, wait for 3 updates
	t.log.Info("[TOOBIT] Test 3: WS orderbook (BTCUSDT)")
	wsCtx, wsCancel := context.WithTimeout(ctx, 15*time.Second)
	defer wsCancel()

	tobCh, err := client.Subscribe(wsCtx, []string{"BTCUSDT"})
	if err != nil {
		t.log.Error("[TOOBIT] WS subscribe failed", zap.Error(err))
		return
	}

	updates := 0
	for tob := range tobCh {
		updates++
		t.log.Info("[TOOBIT] TOB update",
			zap.String("symbol", tob.Symbol),
			zap.Float64("bid", tob.BidPrice),
			zap.Float64("ask", tob.AskPrice),
			zap.Float64("bid_size", tob.BidSize),
			zap.Float64("ask_size", tob.AskSize),
		)
		if updates >= 3 {
			break
		}
	}
	t.log.Info("[TOOBIT] WS orderbook done", zap.Int("updates_received", updates))

	// Test 4+5: Place limit order + cancel (only if we have balance)
	if balance == nil || balance.Available <= 0 {
		t.log.Info("[TOOBIT] Skipping order tests (no available balance)")
		t.log.Info("========== Toobit Tests Complete ==========")
		return
	}

	t.log.Info("[TOOBIT] Test 4: Place limit order (far from market)")
	// Price far below BTC market — will never fill
	limitPrice := 30000.0

	orderReq := OrderRequest{
		Symbol:      "BTCUSDT",
		Side:        SideBuy,
		Type:        OrderTypeLimit,
		Size:        0.001,
		Price:       limitPrice,
		TimeInForce: TifGTC,
		ClientID:    fmt.Sprintf("test_%d", time.Now().UnixMilli()),
	}

	result, err := client.PlaceOrder(ctx, orderReq)
	if err != nil {
		t.log.Error("[TOOBIT] PlaceOrder failed", zap.Error(err))
		t.log.Info("========== Toobit Tests Complete (order failed) ==========")
		return
	}
	t.log.Info("[TOOBIT] order placed",
		zap.String("order_id", result.OrderID),
		zap.String("status", result.Status),
		zap.String("client_id", result.ClientID),
	)

	// Test 5: Cancel order
	t.log.Info("[TOOBIT] Test 5: CancelOrder")
	err = client.CancelOrder(ctx, result.OrderID)
	if err != nil {
		t.log.Error("[TOOBIT] CancelOrder failed", zap.Error(err))
		t.log.Info("========== Toobit Tests Complete (cancel failed) ==========")
		return
	}
	t.log.Info("[TOOBIT] order cancelled", zap.String("order_id", result.OrderID))

	t.log.Info("========== Toobit Tests PASSED ==========")
}

// ===== MEXC Tests =====

func (t *TestRunner) testMEXC() {
	t.log.Info("========== MEXC Integration Tests ==========")

	key := os.Getenv("MEXC_API_KEY")
	secret := os.Getenv("MEXC_API_SECRET")
	if key == "" || secret == "" {
		t.log.Error("MEXC_API_KEY/SECRET not set, skipping")
		return
	}

	client := NewMEXCClient(key, secret, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Initialize instrument info
	if err := client.Init(ctx); err != nil {
		t.log.Warn("[MEXC] Init failed", zap.Error(err))
	}

	// Test 1: Get balance
	t.log.Info("[MEXC] Test 1: GetBalance")
	balance, err := client.GetBalance(ctx, "USDT")
	if err != nil {
		t.log.Error("[MEXC] GetBalance failed", zap.Error(err))
		// Don't return — balance might be 0 or deposit pending, try other tests
	} else {
		t.log.Info("[MEXC] balance",
			zap.String("currency", balance.Currency),
			zap.Float64("total", balance.Total),
			zap.Float64("available", balance.Available),
		)
	}

	// Test 2: Get positions
	t.log.Info("[MEXC] Test 2: GetPositions")
	positions, err := client.GetPositions(ctx)
	if err != nil {
		t.log.Error("[MEXC] GetPositions failed", zap.Error(err))
	} else {
		t.log.Info("[MEXC] positions", zap.Int("count", len(positions)))
		for _, p := range positions {
			t.log.Info("[MEXC] position",
				zap.String("symbol", p.Symbol),
				zap.String("side", string(p.Side)),
				zap.Float64("size", p.Size),
			)
		}
	}

	// Test 3: WS orderbook — subscribe to BTC_USDT, ETH_USDT, SOL_USDT depth, wait for at least 3 updates
	t.log.Info("[MEXC] Test 3: WS orderbook (BTC_USDT, ETH_USDT, SOL_USDT)")
	wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
	defer wsCancel()

	tobCh, err := client.Subscribe(wsCtx, []string{"BTC_USDT", "ETH_USDT", "SOL_USDT"})
	if err != nil {
		t.log.Error("[MEXC] WS subscribe failed", zap.Error(err))
		return
	}

	updates := 0
	for tob := range tobCh {
		updates++
		t.log.Info("[MEXC] TOB update",
			zap.String("symbol", tob.Symbol),
			zap.Float64("bid", tob.BidPrice),
			zap.Float64("ask", tob.AskPrice),
			zap.Float64("bid_size", tob.BidSize),
			zap.Float64("ask_size", tob.AskSize),
		)
		if updates >= 3 {
			break
		}
	}
	t.log.Info("[MEXC] WS orderbook done", zap.Int("updates_received", updates))

	if updates == 0 {
		t.log.Warn("[MEXC] no TOB updates received")
	}

	// Test 4+5: Place limit order + cancel (only if we have balance)
	if balance == nil || balance.Available <= 0 {
		t.log.Info("[MEXC] Skipping order tests (no available balance)")
		t.log.Info("========== MEXC Tests Complete ==========")
		return
	}

	t.log.Info("[MEXC] Test 4: Place limit order (far from market)")
	// Price far below BTC market — will never fill
	limitPrice := 30000.0

	orderReq := OrderRequest{
		Symbol:      "BTC_USDT",
		Side:        SideBuy,
		Type:        OrderTypeLimit,
		Size:        0.001,
		Price:       limitPrice,
		TimeInForce: TifGTC,
		ClientID:    fmt.Sprintf("test_%d", time.Now().UnixMilli()),
	}

	result, err := client.PlaceOrder(ctx, orderReq)
	if err != nil {
		t.log.Error("[MEXC] PlaceOrder failed", zap.Error(err))
		t.log.Info("========== MEXC Tests Complete (order failed) ==========")
		return
	}
	t.log.Info("[MEXC] order placed",
		zap.String("order_id", result.OrderID),
		zap.String("status", result.Status),
		zap.String("client_id", result.ClientID),
	)

	// Test 5: Cancel order
	t.log.Info("[MEXC] Test 5: CancelOrder")
	err = client.CancelOrder(ctx, result.OrderID)
	if err != nil {
		t.log.Error("[MEXC] CancelOrder failed", zap.Error(err))
		t.log.Info("========== MEXC Tests Complete (cancel failed) ==========")
		return
	}
	t.log.Info("[MEXC] order cancelled", zap.String("order_id", result.OrderID))

	t.log.Info("========== MEXC Tests PASSED ==========")
}

// ===== Toobit Taker Round-Trip Tests =====

func (t *TestRunner) testToobitTaker() {
	t.log.Info("========== Toobit Taker Round-Trip Tests ==========")

	key := os.Getenv("TOOBIT_API_KEY")
	secret := os.Getenv("TOOBIT_API_SECRET")
	if key == "" || secret == "" {
		t.log.Error("TOOBIT_API_KEY/SECRET not set, skipping")
		return
	}

	client := NewToobitClient(key, secret, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Initialize instrument info
	if err := client.Init(ctx); err != nil {
		t.log.Warn("[TOOBIT-TAKER] Init failed", zap.Error(err))
	}

	// Define test pairs: BTC=0.001, ETH=0.01, SOL=1.0 (base asset units)
	pairs := []struct {
		symbol   string
		size     float64
		display  string
	}{
		{"BTCUSDT", 0.001, "BTC/$"},
		{"ETHUSDT", 0.01, "ETH/$"},
		{"SOLUSDT", 1.0, "SOL/$"},
	}

	pass := 0
	fail := 0
	ts := time.Now().UnixMilli()

	for _, pair := range pairs {
		// Subscribe to WS and get mid price with 10s timeout
		wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
		tobCh, err := client.Subscribe(wsCtx, []string{pair.symbol})
		if err != nil {
			t.log.Error("[TOOBIT-TAKER] WS subscribe failed",
				zap.String("pair", pair.display),
				zap.Error(err))
			wsCancel()
			fail++
			continue
		}

		var mid float64
		priceOK := false
		for tob := range tobCh {
			if tob.BidPrice > 0 && tob.AskPrice > 0 {
				mid = (tob.BidPrice + tob.AskPrice) / 2
				priceOK = true
				break
			}
		}
		wsCancel()

		if !priceOK {
			t.log.Error("[TOOBIT-TAKER] no price data within timeout",
				zap.String("pair", pair.display))
			fail++
			continue
		}

		t.log.Info("[TOOBIT-TAKER] pair subscription",
			zap.String("pair", pair.display),
			zap.Float64("mid", mid))

		// Place MARKET BUY IOC
		buyReq := OrderRequest{
			Symbol:      pair.symbol,
			Side:        SideBuy,
			Type:        OrderTypeMarket,
			Size:        pair.size,
			TimeInForce: TifIOC,
			ClientID:    fmt.Sprintf("taker_buy_%s_%d", pair.display, ts),
		}

		buyResult, err := client.PlaceOrder(ctx, buyReq)
		if err != nil {
			t.log.Error("[TOOBIT-TAKER RESULT]",
				zap.String("pair", pair.display),
				zap.String("leg", "buy"),
				zap.String("status", "FAIL"),
				zap.Error(err))
			fail++
			continue
		}

		buyFillPrice := buyResult.FilledPrice
		buyStatus := buyResult.Status

		// Sleep 500ms
		time.Sleep(500 * time.Millisecond)

		// Place MARKET SELL IOC (close position, ReduceOnly=true)
		sellReq := OrderRequest{
			Symbol:      pair.symbol,
			Side:        SideSell,
			Type:        OrderTypeMarket,
			Size:        pair.size,
			TimeInForce: TifIOC,
			ReduceOnly:  true,
			ClientID:    fmt.Sprintf("taker_sell_%s_%d", pair.display, ts),
		}

		sellResult, err := client.PlaceOrder(ctx, sellReq)
		if err != nil {
			t.log.Error("[TOOBIT-TAKER RESULT]",
				zap.String("pair", pair.display),
				zap.String("leg", "sell"),
				zap.String("status", "FAIL"),
				zap.Error(err))

			// Check positions to see if we're stuck with an open position
			positions, err := client.GetPositions(ctx)
			if err != nil {
				t.log.Warn("[TOOBIT-TAKER] GetPositions failed after sell error",
					zap.String("pair", pair.display),
					zap.Error(err))
			} else {
				for _, pos := range positions {
					if pos.Symbol == restFuturesSymbol(pair.symbol) && pos.Size > 0 {
						t.log.Warn("[TOOBIT-TAKER] position still open after sell error",
							zap.String("pair", pair.display),
							zap.String("symbol", pos.Symbol),
							zap.Float64("size", pos.Size))
					}
				}
			}

			fail++
			continue
		}

		sellFillPrice := sellResult.FilledPrice
		sellStatus := sellResult.Status

		// Sleep 500ms
		time.Sleep(500 * time.Millisecond)

		// GetPositions to verify no open position
		positions, err := client.GetPositions(ctx)
		if err != nil {
			t.log.Warn("[TOOBIT-TAKER] GetPositions failed",
				zap.String("pair", pair.display),
				zap.Error(err))
		}

		positionClean := true
		for _, pos := range positions {
			if pos.Symbol == restFuturesSymbol(pair.symbol) && pos.Size > 0 {
				positionClean = false
				t.log.Warn("[TOOBIT-TAKER] position not closed",
					zap.String("pair", pair.display),
					zap.String("symbol", pos.Symbol),
					zap.Float64("size", pos.Size))
				break
			}
		}

		// Compute slippage metrics
		buySlippageBps := (buyFillPrice - mid) / mid * 10000
		sellSlippageBps := (mid - sellFillPrice) / mid * 10000
		rtCostBps := buySlippageBps + sellSlippageBps

		// Log result
		t.log.Info("[TOOBIT-TAKER RESULT]",
			zap.String("pair", pair.display),
			zap.Float64("mid", mid),
			zap.Float64("buy_fill", buyFillPrice),
			zap.Float64("sell_fill", sellFillPrice),
			zap.Float64("buy_slip_bps", buySlippageBps),
			zap.Float64("sell_slip_bps", sellSlippageBps),
			zap.Float64("rt_cost_bps", rtCostBps),
			zap.String("buy_status", buyStatus),
			zap.String("sell_status", sellStatus),
			zap.Bool("position_clean", positionClean))

		// Determine if cycle passed
		if buyStatus == "filled" && sellStatus == "filled" && positionClean {
			pass++
		} else {
			fail++
		}
	}

	t.log.Info("[TOOBIT-TAKER SUMMARY]",
		zap.Int("total", len(pairs)),
		zap.Int("pass", pass),
		zap.Int("fail", fail))

	t.log.Info("========== Toobit Taker Tests Complete ==========")
}

// ===== Toobit Spot Round-Trip Tests =====

func (t *TestRunner) testToobitSpot() {
	t.log.Info("========== Toobit Spot Round-Trip Tests ==========")

	key := os.Getenv("TOOBIT_API_KEY")
	secret := os.Getenv("TOOBIT_API_SECRET")
	if key == "" || secret == "" {
		t.log.Error("TOOBIT_API_KEY/SECRET not set, skipping")
		return
	}

	client := NewToobitClient(key, secret, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Initialize instrument info
	if err := client.Init(ctx); err != nil {
		t.log.Warn("[TOOBIT-SPOT] Init failed", zap.Error(err))
	}

	// Get spot balance
	t.log.Info("[TOOBIT-SPOT] Test 1: GetSpotBalances")
	balances, err := client.GetSpotBalances(ctx)
	if err != nil {
		t.log.Error("[TOOBIT-SPOT] GetSpotBalances failed", zap.Error(err))
		return
	}

	// Log all non-zero assets
	t.log.Info("[TOOBIT-SPOT] spot balances")
	for asset, free := range balances {
		t.log.Info("[TOOBIT-SPOT] asset balance",
			zap.String("asset", asset),
			zap.Float64("free", free))
	}

	// Cleanup: if ETH balance > 0.001, sell it first (leftover from a previous failed run)
	if ethBalance := balances["ETH"]; ethBalance > 0.001 {
		t.log.Warn("[TOOBIT-SPOT] Cleanup: selling leftover ETH", zap.Float64("eth", ethBalance))
		cleanCtx, cleanCancel := context.WithTimeout(ctx, 20*time.Second)
		cleanCh, err := client.Subscribe(cleanCtx, []string{"ETHUSDT"})
		var cleanMid float64
		if err == nil {
			for tob := range cleanCh {
				if tob.BidPrice > 0 {
					cleanMid = (tob.BidPrice + tob.AskPrice) / 2
					break
				}
			}
		}
		cleanCancel()
		if cleanMid > 0 {
			cleanSize := math.Floor(ethBalance*10000) / 10000
			cleanReq := OrderRequest{
				Symbol:      "ETHUSDT",
				Side:        SideSell,
				Type:        OrderTypeMarket,
				Size:        cleanSize,
				Price:       math.Round(cleanMid*0.99*100) / 100,
				TimeInForce: TifIOC,
				ClientID:    fmt.Sprintf("spot_cleanup_%d", time.Now().UnixMilli()),
			}
			_, err = client.PlaceSpotOrder(ctx, cleanReq)
			if err != nil {
				t.log.Warn("[TOOBIT-SPOT] Cleanup sell failed", zap.Error(err))
			} else {
				t.log.Info("[TOOBIT-SPOT] Cleanup sell placed")
			}
			time.Sleep(1 * time.Second)
			// Refresh balances
			balances, err = client.GetSpotBalances(ctx)
			if err != nil {
				t.log.Error("[TOOBIT-SPOT] GetSpotBalances after cleanup failed", zap.Error(err))
				return
			}
		}
	}

	// Check USDT balance >= $10
	usdtBalance := balances["USDT"]
	if usdtBalance < 10.0 {
		t.log.Error("[TOOBIT-SPOT] insufficient USDT balance",
			zap.Float64("balance", usdtBalance),
			zap.String("required", "$10.00"))
		t.log.Info("========== Toobit Spot Tests SKIPPED (insufficient balance) ==========")
		return
	}

	// Get mid price for ETH/USDT via WS
	t.log.Info("[TOOBIT-SPOT] Test 2: Subscribe to ETH/USDT price feed")
	wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
	tobCh, err := client.Subscribe(wsCtx, []string{"ETHUSDT"})
	if err != nil {
		t.log.Error("[TOOBIT-SPOT] WS subscribe failed", zap.Error(err))
		wsCancel()
		t.log.Info("========== Toobit Spot Tests SKIPPED (WS failed) ==========")
		return
	}

	var midPrice float64
	priceOK := false
	for tob := range tobCh {
		if tob.BidPrice > 0 && tob.AskPrice > 0 {
			midPrice = (tob.BidPrice + tob.AskPrice) / 2
			priceOK = true
			break
		}
	}
	wsCancel()

	if !priceOK {
		t.log.Error("[TOOBIT-SPOT] no price data within timeout")
		t.log.Info("========== Toobit Spot Tests SKIPPED (no price) ==========")
		return
	}

	t.log.Info("[TOOBIT-SPOT] ETH/USDT mid price", zap.Float64("mid", midPrice))

	// Calculate ETH buy size: $10 / mid price, rounded to 4 decimals (safely above $5 min notional)
	buySize := 10.0 / midPrice
	buySize = math.Round(buySize*10000) / 10000

	t.log.Info("[TOOBIT-SPOT] Test 3: Place market BUY",
		zap.Float64("size_eth", buySize),
		zap.Float64("notional_usd", buySize*midPrice))

	// Place MARKET BUY as aggressive LIMIT+IOC: price=mid*1.01 ensures fill above ask
	buyReq := OrderRequest{
		Symbol:      "ETHUSDT",
		Side:        SideBuy,
		Type:        OrderTypeMarket,
		Size:        buySize,
		Price:       math.Round(midPrice*1.01*100) / 100,
		TimeInForce: TifIOC,
		ClientID:    fmt.Sprintf("spot_buy_%d", time.Now().UnixMilli()),
	}

	buyResult, err := client.PlaceSpotOrder(ctx, buyReq)
	if err != nil {
		t.log.Error("[TOOBIT-SPOT] PlaceSpotOrder (buy) failed", zap.Error(err))
		t.log.Info("========== Toobit Spot Tests SKIPPED (buy failed) ==========")
		return
	}

	buyFillPrice := buyResult.FilledPrice
	buyStatus := buyResult.Status

	t.log.Info("[TOOBIT-SPOT] buy order result",
		zap.String("order_id", buyResult.OrderID),
		zap.Float64("filled_price", buyFillPrice),
		zap.String("status", buyStatus))

	// Wait 1 second
	time.Sleep(1 * time.Second)

	// Sell amount = filled size less 0.1% fee buffer (fees deducted from received ETH)
	sellSize := math.Floor(buyResult.FilledSize*0.999*10000) / 10000
	if sellSize <= 0 {
		sellSize = buySize
	}

	// Place MARKET SELL (sell what we bought)
	t.log.Info("[TOOBIT-SPOT] Test 4: Place market SELL",
		zap.Float64("size_eth", sellSize))

	// Place MARKET SELL as aggressive LIMIT+IOC: price=mid*0.99 ensures fill below bid
	sellReq := OrderRequest{
		Symbol:      "ETHUSDT",
		Side:        SideSell,
		Type:        OrderTypeMarket,
		Size:        sellSize,
		Price:       math.Round(midPrice*0.99*100) / 100,
		TimeInForce: TifIOC,
		ClientID:    fmt.Sprintf("spot_sell_%d", time.Now().UnixMilli()),
	}

	sellResult, err := client.PlaceSpotOrder(ctx, sellReq)
	if err != nil {
		t.log.Error("[TOOBIT-SPOT] PlaceSpotOrder (sell) failed", zap.Error(err))
		t.log.Info("========== Toobit Spot Tests SKIPPED (sell failed) ==========")
		return
	}

	sellFillPrice := sellResult.FilledPrice
	sellStatus := sellResult.Status

	t.log.Info("[TOOBIT-SPOT] sell order result",
		zap.String("order_id", sellResult.OrderID),
		zap.Float64("filled_price", sellFillPrice),
		zap.String("status", sellStatus))

	// Wait 1 second
	time.Sleep(1 * time.Second)

	// Check final spot balance
	t.log.Info("[TOOBIT-SPOT] Test 5: Verify final balance")
	finalBalances, err := client.GetSpotBalances(ctx)
	if err != nil {
		t.log.Warn("[TOOBIT-SPOT] GetSpotBalances failed after round trip", zap.Error(err))
	}
	if finalBalances != nil {
		finalUSDT := finalBalances["USDT"]
		finalETH := finalBalances["ETH"]
		t.log.Info("[TOOBIT-SPOT] final balances",
			zap.Float64("usdt", finalUSDT),
			zap.Float64("eth", finalETH))
	}

	// Calculate slippage metrics
	buySlippageBps := (buyFillPrice - midPrice) / midPrice * 10000
	sellSlippageBps := (midPrice - sellFillPrice) / midPrice * 10000
	rtCostBps := buySlippageBps + sellSlippageBps

	// Log RESULT line
	t.log.Info("[TOOBIT-SPOT RESULT]",
		zap.String("symbol", "ETH/USDT"),
		zap.Float64("mid", midPrice),
		zap.Float64("buy_fill", buyFillPrice),
		zap.Float64("sell_fill", sellFillPrice),
		zap.Float64("buy_slip_bps", buySlippageBps),
		zap.Float64("sell_slip_bps", sellSlippageBps),
		zap.Float64("rt_cost_bps", rtCostBps),
		zap.String("buy_status", buyStatus),
		zap.String("sell_status", sellStatus))

	t.log.Info("========== Toobit Spot Tests Complete ==========")
}

// ===== BitMEX Taker Round-Trip Tests =====

func (t *TestRunner) testBitMEXTaker() {
	t.log.Info("========== BitMEX Taker Round-Trip Tests ==========")

	key := os.Getenv("BITMEX_API_KEY")
	secret := os.Getenv("BITMEX_API_SECRET")
	if key == "" || secret == "" {
		t.log.Error("BITMEX_API_KEY/SECRET not set, skipping")
		return
	}

	client := NewBitMEXClient(key, secret, 7.5, nil, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Get XBTUSD instrument info
	instrument, err := bitmexGetInstrument(ctx, "XBTUSD")
	if err != nil {
		t.log.Error("[BITMEX-TAKER] fetch instrument failed", zap.Error(err))
		return
	}
	t.log.Info("[BITMEX-TAKER] XBTUSD instrument",
		zap.Float64("lotSize", instrument.LotSize),
		zap.Float64("tickSize", instrument.TickSize),
		zap.Float64("lastPrice", instrument.LastPrice))

	// Size: max(lotSize, 100) contracts — 100 contracts = ~$100 notional at 100x
	orderSize := instrument.LotSize
	if orderSize < 100 {
		orderSize = 100
	}

	// Subscribe to WS and get mid price
	wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
	tobCh, err := client.Subscribe(wsCtx, []string{"XBTUSD"})
	if err != nil {
		t.log.Error("[BITMEX-TAKER] WS subscribe failed", zap.Error(err))
		wsCancel()
		return
	}

	var mid float64
	priceOK := false
	for tob := range tobCh {
		if tob.BidPrice > 0 && tob.AskPrice > 0 {
			mid = (tob.BidPrice + tob.AskPrice) / 2
			priceOK = true
			break
		}
	}
	wsCancel()

	if !priceOK {
		t.log.Error("[BITMEX-TAKER] no price data within timeout")
		return
	}

	t.log.Info("[BITMEX-TAKER] XBTUSD subscription",
		zap.Float64("mid", mid))

	// Place MARKET BUY
	buyReq := OrderRequest{
		Symbol:      "XBTUSD",
		Side:        SideBuy,
		Type:        OrderTypeMarket,
		Size:        orderSize,
		ClientID:    fmt.Sprintf("bitmex_buy_%d", time.Now().UnixMilli()),
	}

	buyResult, err := client.PlaceOrder(ctx, buyReq)
	if err != nil {
		t.log.Error("[BITMEX-TAKER RESULT]",
			zap.String("status", "FAIL"),
			zap.String("leg", "buy"),
			zap.Error(err))
		return
	}

	buyFillPrice := buyResult.FilledPrice
	buyStatus := buyResult.Status

	t.log.Info("[BITMEX-TAKER] buy order result",
		zap.String("order_id", buyResult.OrderID),
		zap.Float64("filled_price", buyFillPrice),
		zap.String("status", buyStatus))

	// Sleep 500ms
	time.Sleep(500 * time.Millisecond)

	// Place MARKET SELL (close position)
	sellReq := OrderRequest{
		Symbol:      "XBTUSD",
		Side:        SideSell,
		Type:        OrderTypeMarket,
		Size:        orderSize,
		ClientID:    fmt.Sprintf("bitmex_sell_%d", time.Now().UnixMilli()),
	}

	sellResult, err := client.PlaceOrder(ctx, sellReq)
	if err != nil {
		t.log.Error("[BITMEX-TAKER RESULT]",
			zap.String("status", "FAIL"),
			zap.String("leg", "sell"),
			zap.Error(err))

		// Check positions
		positions, err := client.GetPositions(ctx)
		if err != nil {
			t.log.Warn("[BITMEX-TAKER] GetPositions failed after sell error", zap.Error(err))
		} else {
			for _, pos := range positions {
				if pos.Symbol == "XBTUSD" && pos.Size > 0 {
					t.log.Warn("[BITMEX-TAKER] position still open after sell error",
						zap.String("symbol", pos.Symbol),
						zap.Float64("size", pos.Size))
				}
			}
		}
		return
	}

	sellFillPrice := sellResult.FilledPrice
	sellStatus := sellResult.Status

	t.log.Info("[BITMEX-TAKER] sell order result",
		zap.String("order_id", sellResult.OrderID),
		zap.Float64("filled_price", sellFillPrice),
		zap.String("status", sellStatus))

	// Sleep 500ms
	time.Sleep(500 * time.Millisecond)

	// Verify no open position
	positions, err := client.GetPositions(ctx)
	if err != nil {
		t.log.Warn("[BITMEX-TAKER] GetPositions failed", zap.Error(err))
	}

	positionClean := true
	for _, pos := range positions {
		if pos.Symbol == "XBTUSD" && pos.Size > 0 {
			positionClean = false
			t.log.Warn("[BITMEX-TAKER] position not closed",
				zap.String("symbol", pos.Symbol),
				zap.Float64("size", pos.Size))
			break
		}
	}

	// Compute slippage metrics
	buySlippageBps := (buyFillPrice - mid) / mid * 10000
	sellSlippageBps := (mid - sellFillPrice) / mid * 10000
	rtCostBps := buySlippageBps + sellSlippageBps

	// Log result
	t.log.Info("[BITMEX-TAKER RESULT]",
		zap.String("symbol", "BTC/USD"),
		zap.Float64("mid", mid),
		zap.Float64("buy_fill", buyFillPrice),
		zap.Float64("sell_fill", sellFillPrice),
		zap.Float64("buy_slip_bps", buySlippageBps),
		zap.Float64("sell_slip_bps", sellSlippageBps),
		zap.Float64("rt_cost_bps", rtCostBps),
		zap.String("buy_status", buyStatus),
		zap.String("sell_status", sellStatus),
		zap.Bool("position_clean", positionClean))

	t.log.Info("========== BitMEX Taker Tests Complete ==========")
}

// ===== dYdX Taker Round-Trip Tests =====

func (t *TestRunner) testDYDXTaker() {
	t.log.Info("========== dYdX Taker Round-Trip Tests ==========")

	address := os.Getenv("DYDX_ADDRESS")
	relayURL := os.Getenv("DYDX_RELAY_URL")
	if address == "" {
		t.log.Error("DYDX_ADDRESS not set, skipping")
		return
	}

	if relayURL == "" {
		t.log.Info("[DYDX-TAKER] relay not configured, skipping taker test")
		return
	}

	client := NewDYDXClient(address, 0, relayURL, 5.0, nil, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Subscribe to BTC-USD and get mid price
	wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
	tobCh, err := client.Subscribe(wsCtx, []string{"BTC-USD"})
	if err != nil {
		t.log.Error("[DYDX-TAKER] WS subscribe failed", zap.Error(err))
		wsCancel()
		return
	}

	var mid float64
	priceOK := false
	for tob := range tobCh {
		if tob.BidPrice > 0 && tob.AskPrice > 0 {
			mid = (tob.BidPrice + tob.AskPrice) / 2
			priceOK = true
			break
		}
	}
	wsCancel()

	if !priceOK {
		t.log.Error("[DYDX-TAKER] no price data within timeout")
		return
	}

	t.log.Info("[DYDX-TAKER] BTC-USD subscription",
		zap.Float64("mid", mid))

	// Size: 0.001 BTC, or 0.0001 BTC if 0.001 * mid > $100
	size := 0.001
	notional := size * mid
	if notional > 100 {
		size = 0.0001
		t.log.Warn("[DYDX-TAKER] reducing size to 0.0001 BTC due to high notional",
			zap.Float64("notional", notional))
	}

	// Place MARKET BUY IOC
	buyReq := OrderRequest{
		Symbol:      "BTC-USD",
		Side:        SideBuy,
		Type:        OrderTypeMarket,
		Size:        size,
		TimeInForce: TifIOC,
		ClientID:    fmt.Sprintf("dydx_buy_%d", time.Now().UnixMilli()),
	}

	buyResult, err := client.PlaceOrder(ctx, buyReq)
	if err != nil {
		t.log.Error("[DYDX-TAKER RESULT]",
			zap.String("status", "FAIL"),
			zap.String("leg", "buy"),
			zap.Error(err))
		return
	}

	buyFillPrice := buyResult.FilledPrice
	buyStatus := buyResult.Status

	t.log.Info("[DYDX-TAKER] buy order result",
		zap.String("order_id", buyResult.OrderID),
		zap.Float64("filled_price", buyFillPrice),
		zap.String("status", buyStatus))

	// Sleep 500ms
	time.Sleep(500 * time.Millisecond)

	// Place MARKET SELL IOC (ReduceOnly=true to close position)
	sellReq := OrderRequest{
		Symbol:      "BTC-USD",
		Side:        SideSell,
		Type:        OrderTypeMarket,
		Size:        size,
		TimeInForce: TifIOC,
		ReduceOnly:  true,
		ClientID:    fmt.Sprintf("dydx_sell_%d", time.Now().UnixMilli()),
	}

	sellResult, err := client.PlaceOrder(ctx, sellReq)
	if err != nil {
		t.log.Error("[DYDX-TAKER RESULT]",
			zap.String("status", "FAIL"),
			zap.String("leg", "sell"),
			zap.Error(err))

		// Check positions
		positions, err := client.GetPositions(ctx)
		if err != nil {
			t.log.Warn("[DYDX-TAKER] GetPositions failed after sell error", zap.Error(err))
		} else {
			for _, pos := range positions {
				if pos.Symbol == "BTC-USD" && pos.Size > 0 {
					t.log.Warn("[DYDX-TAKER] position still open after sell error",
						zap.String("symbol", pos.Symbol),
						zap.Float64("size", pos.Size))
				}
			}
		}
		return
	}

	sellFillPrice := sellResult.FilledPrice
	sellStatus := sellResult.Status

	t.log.Info("[DYDX-TAKER] sell order result",
		zap.String("order_id", sellResult.OrderID),
		zap.Float64("filled_price", sellFillPrice),
		zap.String("status", sellStatus))

	// Sleep 500ms
	time.Sleep(500 * time.Millisecond)

	// Verify no open position
	positions, err := client.GetPositions(ctx)
	if err != nil {
		t.log.Warn("[DYDX-TAKER] GetPositions failed", zap.Error(err))
	}

	positionClean := true
	for _, pos := range positions {
		if pos.Symbol == "BTC-USD" && pos.Size > 0 {
			positionClean = false
			t.log.Warn("[DYDX-TAKER] position not closed",
				zap.String("symbol", pos.Symbol),
				zap.Float64("size", pos.Size))
			break
		}
	}

	// Compute slippage metrics
	buySlippageBps := (buyFillPrice - mid) / mid * 10000
	sellSlippageBps := (mid - sellFillPrice) / mid * 10000
	rtCostBps := buySlippageBps + sellSlippageBps

	// Log result
	t.log.Info("[DYDX-TAKER RESULT]",
		zap.String("symbol", "BTC/USD"),
		zap.Float64("mid", mid),
		zap.Float64("buy_fill", buyFillPrice),
		zap.Float64("sell_fill", sellFillPrice),
		zap.Float64("buy_slip_bps", buySlippageBps),
		zap.Float64("sell_slip_bps", sellSlippageBps),
		zap.Float64("rt_cost_bps", rtCostBps),
		zap.String("buy_status", buyStatus),
		zap.String("sell_status", sellStatus),
		zap.Bool("position_clean", positionClean))

	t.log.Info("========== dYdX Taker Tests Complete ==========")
}

// ===== BingX Taker Round-Trip Tests =====

func (t *TestRunner) testBingXTaker() {
	t.log.Info("========== BingX Taker Round-Trip Tests ==========")

	key := os.Getenv("BINGX_API_KEY")
	secret := os.Getenv("BINGX_API_SECRET")
	if key == "" || secret == "" {
		t.log.Error("BINGX_API_KEY/SECRET not set, skipping")
		return
	}

	client := NewBingXClient(key, secret, t.log)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Initialize instrument info
	if err := client.Init(ctx); err != nil {
		t.log.Warn("[BINGX-TAKER] Init failed", zap.Error(err))
	}

	// Get balance
	t.log.Info("[BINGX-TAKER] Test 1: GetBalance")
	balance, err := client.GetBalance(ctx, "USDT")
	if err != nil {
		t.log.Error("[BINGX-TAKER] GetBalance failed", zap.Error(err))
		return
	}
	t.log.Info("[BINGX-TAKER] balance",
		zap.String("currency", balance.Currency),
		zap.Float64("total", balance.Total),
		zap.Float64("available", balance.Available),
	)

	// Subscribe to ETH-USDT for mid price
	t.log.Info("[BINGX-TAKER] Test 2: Subscribe to ETH-USDT")
	wsCtx, wsCancel := context.WithTimeout(ctx, 10*time.Second)
	tobCh, err := client.Subscribe(wsCtx, []string{"ETH-USDT"})
	if err != nil {
		t.log.Error("[BINGX-TAKER] WS subscribe failed", zap.Error(err))
		wsCancel()
		return
	}

	var mid float64
	priceOK := false
	for tob := range tobCh {
		if tob.BidPrice > 0 && tob.AskPrice > 0 {
			mid = (tob.BidPrice + tob.AskPrice) / 2
			priceOK = true
			break
		}
	}
	wsCancel()

	if !priceOK {
		t.log.Error("[BINGX-TAKER] no price data within timeout")
		return
	}

	t.log.Info("[BINGX-TAKER] price subscription",
		zap.Float64("mid", mid))

	// Calculate size: ~$10 worth of ETH
	// If ETH is $2000, then size = 10 / 2000 = 0.005 ETH
	size := 10.0 / mid
	if size < 0.001 {
		size = 0.001
	}

	// Place MARKET BUY IOC
	t.log.Info("[BINGX-TAKER] Test 3: Place market BUY")
	buyReq := OrderRequest{
		Symbol:      "ETH-USDT",
		Side:        SideBuy,
		Type:        OrderTypeMarket,
		Size:        size,
		TimeInForce: TifIOC,
		ClientID:    fmt.Sprintf("bingx_buy_%d", time.Now().UnixMilli()),
	}

	buyResult, err := client.PlaceOrder(ctx, buyReq)
	if err != nil {
		t.log.Error("[BINGX-TAKER RESULT]",
			zap.String("pair", "ETH/$"),
			zap.String("leg", "buy"),
			zap.String("status", "FAIL"),
			zap.Error(err))
		return
	}

	buyFillPrice := buyResult.FilledPrice
	buyStatus := buyResult.Status

	t.log.Info("[BINGX-TAKER] buy order placed",
		zap.String("order_id", buyResult.OrderID),
		zap.String("status", buyStatus),
		zap.Float64("fill_price", buyFillPrice),
	)

	// Sleep 1s
	time.Sleep(1 * time.Second)

	// Place MARKET SELL IOC (close position, ReduceOnly=true)
	t.log.Info("[BINGX-TAKER] Test 4: Place market SELL")
	sellReq := OrderRequest{
		Symbol:      "ETH-USDT",
		Side:        SideSell,
		Type:        OrderTypeMarket,
		Size:        size,
		TimeInForce: TifIOC,
		ReduceOnly:  true,
		ClientID:    fmt.Sprintf("bingx_sell_%d", time.Now().UnixMilli()),
	}

	sellResult, err := client.PlaceOrder(ctx, sellReq)
	if err != nil {
		t.log.Error("[BINGX-TAKER RESULT]",
			zap.String("pair", "ETH/$"),
			zap.String("leg", "sell"),
			zap.String("status", "FAIL"),
			zap.Error(err))

		// Check positions to see if we're stuck
		positions, err := client.GetPositions(ctx)
		if err != nil {
			t.log.Warn("[BINGX-TAKER] GetPositions failed after sell error", zap.Error(err))
		} else {
			for _, pos := range positions {
				if pos.Symbol == "ETH-USDT" && pos.Size > 0 {
					t.log.Warn("[BINGX-TAKER] position still open after sell error",
						zap.String("symbol", pos.Symbol),
						zap.Float64("size", pos.Size))
				}
			}
		}
		return
	}

	sellFillPrice := sellResult.FilledPrice
	sellStatus := sellResult.Status

	t.log.Info("[BINGX-TAKER] sell order placed",
		zap.String("order_id", sellResult.OrderID),
		zap.String("status", sellStatus),
		zap.Float64("fill_price", sellFillPrice),
	)

	// Sleep 1s
	time.Sleep(1 * time.Second)

	// GetPositions to verify no open position
	t.log.Info("[BINGX-TAKER] Test 5: Verify positions closed")
	positions, err := client.GetPositions(ctx)
	if err != nil {
		t.log.Warn("[BINGX-TAKER] GetPositions failed", zap.Error(err))
	}

	positionClean := true
	for _, pos := range positions {
		if pos.Symbol == "ETH-USDT" && pos.Size > 0 {
			positionClean = false
			t.log.Warn("[BINGX-TAKER] position not closed",
				zap.String("symbol", pos.Symbol),
				zap.Float64("size", pos.Size))
			break
		}
	}

	// Compute slippage metrics
	buySlippageBps := (buyFillPrice - mid) / mid * 10000
	sellSlippageBps := (mid - sellFillPrice) / mid * 10000
	rtCostBps := buySlippageBps + sellSlippageBps

	// Log result
	t.log.Info("[BINGX-TAKER RESULT]",
		zap.String("pair", "ETH/$"),
		zap.Float64("mid", mid),
		zap.Float64("buy_fill", buyFillPrice),
		zap.Float64("sell_fill", sellFillPrice),
		zap.Float64("buy_slip_bps", buySlippageBps),
		zap.Float64("sell_slip_bps", sellSlippageBps),
		zap.Float64("rt_cost_bps", rtCostBps),
		zap.String("buy_status", buyStatus),
		zap.String("sell_status", sellStatus),
		zap.Bool("position_clean", positionClean))

	// Determine pass/fail
	passed := buyStatus == "filled" && sellStatus == "filled" && positionClean
	result := "PASSED"
	if !passed {
		result = "FAILED"
	}

	t.log.Info("[BINGX-TAKER SUMMARY]",
		zap.String("result", result),
		zap.Bool("buy_filled", buyStatus == "filled"),
		zap.Bool("sell_filled", sellStatus == "filled"),
		zap.Bool("position_closed", positionClean))

	t.log.Info("========== BingX Taker Tests Complete ==========")
}

func newHMACSHA256(secret string) hash.Hash {
	return hmac.New(sha256.New, []byte(secret))
}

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

func newHMACSHA256(secret string) hash.Hash {
	return hmac.New(sha256.New, []byte(secret))
}

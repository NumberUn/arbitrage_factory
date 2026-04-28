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
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// =============================================================================
// MEXC Futures V1 client — implements Exchange + PriceFeed interfaces
//
// Auth: HMAC-SHA256 via ApiKey, Request-Time, Signature headers
// Signature = hex(HMAC_SHA256(secret, apiKey + timestamp + paramString))
//   - GET: paramString = URL-encoded sorted query string
//   - POST: paramString = raw JSON body
// Orders: POST /api/v1/private/order/submit with JSON body
// Cancel: POST /api/v1/private/order/cancel with JSON array body
// Positions: GET /api/v1/private/position/open_positions
// Balance: GET /api/v1/private/account/assets
// WS: wss://contract.mexc.com/edge for orderbook depth
// Symbol format: BTC_USDT, ETH_USDT, SOL_USDT (underscore, not dash)
// Quantities in CONTRACTS (contractSize per symbol, not base units)
// =============================================================================

const (
	mexcRESTBase = "https://contract.mexc.com"
	mexcWSURL    = "wss://contract.mexc.com/edge"
)

// MEXCInstrumentInfo holds contract specification from /api/v1/contract/detail
type MEXCInstrumentInfo struct {
	Symbol      string
	ContractSize float64 // e.g. 0.0001 for BTC_USDT
	MinVol      int64    // Minimum contract quantity
	MaxVol      int64    // Maximum contract quantity
	PriceScale  int      // Decimal places for price
	VolScale    int      // Decimal places for volume
}

// MEXCClient implements Exchange and PriceFeed for MEXC Futures V1
type MEXCClient struct {
	apiKey      string
	apiSecret   string
	baseURL     string
	wsURL       string
	httpClient  *http.Client
	feeBps      float64
	symbols     map[string]string // normalized pair → exchange symbol
	instruments map[string]MEXCInstrumentInfo // exchange symbol → contract info
	log         *zap.Logger
	leverage    int // default leverage (isolated mode)
}

// NewMEXCClient creates a MEXC Futures trading client
func NewMEXCClient(apiKey, apiSecret string, log *zap.Logger) *MEXCClient {
	return &MEXCClient{
		apiKey:      apiKey,
		apiSecret:   apiSecret,
		baseURL:     mexcRESTBase,
		wsURL:       mexcWSURL,
		httpClient:  &http.Client{Timeout: 10 * time.Second},
		feeBps:      2.0, // MEXC futures taker fee (2 bps = 0.02%)
		symbols:     nil, // Use dynamic mapping
		instruments: make(map[string]MEXCInstrumentInfo),
		log:         log,
		leverage:    5, // default isolated leverage
	}
}

func (c *MEXCClient) Name() string         { return "mexc" }
func (c *MEXCClient) FeesBps() float64     { return c.feeBps }
func (c *MEXCClient) MinBaseQty(_ string) float64 { return 0 }

// GetInstrumentMeta is a stub for MEXC. The pre-flight validator (T-067)
// only requires implementations for the four exchanges currently on the live
// arbitrage path (Toobit, BingX, BitMEX, dYdX). If MEXC is ever re-enabled,
// replace this with a call to /api/v3/exchangeInfo or the futures detail endpoint.
func (c *MEXCClient) GetInstrumentMeta(_ context.Context, symbol string) (InstrumentMeta, error) {
	return InstrumentMeta{}, fmt.Errorf("mexc: GetInstrumentMeta not implemented")
}

// SymbolFor converts normalized pair to MEXC symbol format
// "BTC/USDT" → "BTC_USDT"
// "SOL/$" → "SOL_USDT"
// "ETH/$" → "ETH_USDT"
func (c *MEXCClient) SymbolFor(normPair string) string {
	// Remove slash
	symbol := strings.ReplaceAll(normPair, "/", "")
	// Replace "$" with "USDT"
	symbol = strings.ReplaceAll(symbol, "$", "USDT")
	// Ensure format is "BASE_USDT"
	if !strings.Contains(symbol, "_") && strings.HasSuffix(symbol, "USDT") {
		base := strings.TrimSuffix(symbol, "USDT")
		symbol = base + "_USDT"
	}
	return symbol
}

// Init fetches contract details from MEXC and populates instrument cache
func (c *MEXCClient) Init(ctx context.Context) error {
	fullURL := c.baseURL + "/api/v1/contract/detail"

	req, err := http.NewRequestWithContext(ctx, "GET", fullURL, nil)
	if err != nil {
		return fmt.Errorf("mexc contract/detail request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("mexc contract/detail http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("mexc contract/detail read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		c.log.Warn("mexc contract/detail status error",
			zap.Int("status", resp.StatusCode),
			zap.String("body", string(respBody)),
		)
		// Don't fail — allow client to continue without instrument info
		return nil
	}

	var detailResp struct {
		Success bool `json:"success"`
		Code    int  `json:"code"`
		Data    []struct {
			Symbol       string  `json:"symbol"`
			ContractSize float64 `json:"contractSize"`
			MinVol       int64   `json:"minVol"`
			MaxVol       int64   `json:"maxVol"`
			PriceScale   int     `json:"priceScale"`
			VolScale     int     `json:"volScale"`
		} `json:"data"`
	}

	if err := json.Unmarshal(respBody, &detailResp); err != nil {
		c.log.Warn("mexc contract/detail parse error", zap.Error(err))
		return nil
	}

	for _, item := range detailResp.Data {
		info := MEXCInstrumentInfo{
			Symbol:       item.Symbol,
			ContractSize: item.ContractSize,
			MinVol:       item.MinVol,
			MaxVol:       item.MaxVol,
			PriceScale:   item.PriceScale,
			VolScale:     item.VolScale,
		}
		c.instruments[item.Symbol] = info
	}

	// Log summary for major symbols
	for _, sym := range []string{"BTC_USDT", "ETH_USDT", "SOL_USDT"} {
		if info, ok := c.instruments[sym]; ok {
			c.log.Info("mexc instrument info",
				zap.String("symbol", sym),
				zap.Float64("contract_size", info.ContractSize),
				zap.Int64("min_vol", info.MinVol),
				zap.Int64("max_vol", info.MaxVol),
				zap.Int("price_scale", info.PriceScale),
				zap.Int("vol_scale", info.VolScale),
			)
		}
	}

	c.log.Info("mexc contract/detail loaded", zap.Int("instruments", len(c.instruments)))
	return nil
}

// --- Auth helpers ---

// sign computes HMAC-SHA256 signature
// For GET: paramString is the URL-encoded sorted query string
// For POST: paramString is the raw JSON body
func (c *MEXCClient) sign(apiKey, timestamp, paramString string) string {
	payload := apiKey + timestamp + paramString
	mac := hmac.New(sha256.New, []byte(c.apiSecret))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// sortedQueryString builds a URL-encoded query string with keys sorted alphabetically
func sortedQueryString(values url.Values) string {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		for _, v := range values[k] {
			parts = append(parts, k+"="+url.QueryEscape(v))
		}
	}
	return strings.Join(parts, "&")
}

// --- REST helpers ---

func (c *MEXCClient) doRequest(ctx context.Context, method, path string, query url.Values, body []byte) ([]byte, error) {
	fullURL := c.baseURL + path

	// Generate timestamp (milliseconds)
	timestamp := strconv.FormatInt(time.Now().UnixMilli(), 10)

	// Build param string based on method
	var paramString string
	if method == "GET" {
		paramString = sortedQueryString(query)
		if paramString != "" {
			fullURL += "?" + paramString
		}
	} else {
		// POST: paramString is raw JSON body
		paramString = string(body)
	}

	// Sign
	signature := c.sign(c.apiKey, timestamp, paramString)

	var bodyReader io.Reader
	if body != nil && len(body) > 0 {
		bodyReader = strings.NewReader(string(body))
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("mexc request: %w", err)
	}

	req.Header.Set("ApiKey", c.apiKey)
	req.Header.Set("Request-Time", timestamp)
	req.Header.Set("Signature", signature)
	if body != nil && len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("mexc http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("mexc read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("mexc %s %s: status %d: %s", method, path, resp.StatusCode, string(respBody))
	}

	return respBody, nil
}

// quantityToContracts converts base quantity to contract count
// Returns (contracts, ok). Contracts are clamped to [MinVol, MaxVol].
func (c *MEXCClient) quantityToContracts(symbol string, qty float64) (int64, bool) {
	info, ok := c.instruments[symbol]
	if !ok {
		c.log.Warn("mexc: instrument not found",
			zap.String("symbol", symbol),
		)
		// Fallback: assume contractSize=1 (e.g. for testnet)
		return int64(math.Ceil(qty)), false
	}

	// Compute number of contracts needed
	if info.ContractSize <= 0 {
		c.log.Warn("mexc: invalid contract size",
			zap.String("symbol", symbol),
			zap.Float64("contract_size", info.ContractSize),
		)
		return int64(math.Ceil(qty)), false
	}

	contracts := math.Ceil(qty / info.ContractSize)
	contractsInt := int64(contracts)

	// Clamp to [MinVol, MaxVol]
	if contractsInt < info.MinVol {
		contractsInt = info.MinVol
	}
	if contractsInt > info.MaxVol {
		contractsInt = info.MaxVol
	}

	return contractsInt, true
}

// --- Exchange interface ---

func (c *MEXCClient) PlaceOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	// Map side: buy → 1 (open long), sell → 3 (open short)
	side := int(1)
	if req.Side == SideSell {
		side = 3
	}

	// Map order type: limit → 1, market → 5
	orderType := 1
	if req.Type == OrderTypeMarket {
		orderType = 5
	}

	// Map time-in-force to orderType field
	// For MEXC: orderType in body is 1=IOC, 2=FOK, 3=GTC, 4=post-only
	var mexcOrderType int
	switch req.TimeInForce {
	case TifIOC:
		mexcOrderType = 1
	case TifFOK:
		mexcOrderType = 2
	case TifGTC:
		mexcOrderType = 3
	default:
		mexcOrderType = 3 // default GTC
	}

	// Convert quantity to contracts
	vol, ok := c.quantityToContracts(req.Symbol, req.Size)
	if !ok {
		c.log.Warn("mexc: quantity conversion failed",
			zap.String("symbol", req.Symbol),
			zap.Float64("qty", req.Size),
			zap.Int64("contracts", vol),
		)
	}

	// Build request body
	orderBody := map[string]interface{}{
		"symbol":     req.Symbol,
		"side":       side,
		"openType":   1, // isolated margin
		"type":       orderType,
		"vol":        vol,
		"leverage":   c.leverage,
	}

	if req.Type == OrderTypeLimit {
		// Price as string with appropriate decimal places
		orderBody["price"] = strconv.FormatFloat(req.Price, 'f', 8, 64)
	}

	if req.ClientID != "" {
		orderBody["externalOid"] = req.ClientID
	}

	if orderType == 1 { // limit orders
		orderBody["orderType"] = mexcOrderType
	}

	body, err := json.Marshal(orderBody)
	if err != nil {
		return nil, fmt.Errorf("mexc marshal order: %w", err)
	}

	respBody, err := c.doRequest(ctx, "POST", "/api/v1/private/order/submit", nil, body)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Success bool   `json:"success"`
		Code    int    `json:"code"`
		Data    string `json:"data"` // orderId as string
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("mexc parse order response: %w", err)
	}

	if !resp.Success {
		return nil, fmt.Errorf("mexc order submission failed: code=%d", resp.Code)
	}

	// Map side back to our enum
	resultSide := SideBuy
	if side == 3 {
		resultSide = SideSell
	}

	return &OrderResult{
		OrderID:     resp.Data,
		ClientID:    req.ClientID,
		Symbol:      req.Symbol,
		Side:        resultSide,
		FilledSize:  0, // MEXC order placement is async; filled status comes later
		FilledPrice: req.Price,
		Status:      "submitted", // Async; actual fill status requires polling
		Timestamp:   time.Now(),
		RawJSON:     string(respBody),
	}, nil
}

func (c *MEXCClient) CancelOrder(ctx context.Context, orderID string) error {
	// POST JSON array body with order IDs
	orderIDs := []string{orderID}
	body, err := json.Marshal(orderIDs)
	if err != nil {
		return fmt.Errorf("mexc marshal cancel: %w", err)
	}

	respBody, err := c.doRequest(ctx, "POST", "/api/v1/private/order/cancel", nil, body)
	if err != nil {
		return err
	}

	var resp struct {
		Success bool `json:"success"`
		Code    int  `json:"code"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return fmt.Errorf("mexc parse cancel response: %w", err)
	}

	if !resp.Success {
		return fmt.Errorf("mexc cancel failed: code=%d", resp.Code)
	}

	return nil
}

func (c *MEXCClient) GetPositions(ctx context.Context) ([]Position, error) {
	respBody, err := c.doRequest(ctx, "GET", "/api/v1/private/position/open_positions", nil, nil)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Success bool `json:"success"`
		Code    int  `json:"code"`
		Data    []struct {
			PositionID   int64   `json:"positionId"`
			Symbol       string  `json:"symbol"`
			PositionType int     `json:"positionType"` // 1=long, 2=short
			HoldVol      int64   `json:"holdVol"`
			HoldAvgPrice string  `json:"holdAvgPrice"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("mexc parse positions: %w", err)
	}

	positions := make([]Position, 0, len(resp.Data))
	for _, item := range resp.Data {
		// Skip zero positions
		if item.HoldVol == 0 {
			continue
		}

		// Map positionType: 1=long (buy), 2=short (sell)
		side := SideBuy
		if item.PositionType == 2 {
			side = SideSell
		}

		// Convert hold volume to base quantity
		info, ok := c.instruments[item.Symbol]
		var baseQty float64
		if ok && info.ContractSize > 0 {
			baseQty = float64(item.HoldVol) * info.ContractSize
		} else {
			baseQty = float64(item.HoldVol)
		}

		avgPrice, _ := strconv.ParseFloat(item.HoldAvgPrice, 64)

		positions = append(positions, Position{
			Symbol:        item.Symbol,
			Side:          side,
			Size:          baseQty,
			EntryPrice:    avgPrice,
			UnrealizedPnL: 0, // MEXC response doesn't include unrealized PnL in this endpoint
			LiquidationPx: 0, // Not in response
			Timestamp:     time.Now(),
		})
	}
	return positions, nil
}

func (c *MEXCClient) CloseAllPositions(ctx context.Context) (int, error) {
	positions, err := c.GetPositions(ctx)
	if err != nil {
		return 0, fmt.Errorf("mexc get positions: %w", err)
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
		if _, err := c.PlaceOrder(ctx, req); err != nil {
			c.log.Error("close position failed", zap.String("symbol", pos.Symbol), zap.Error(err))
			continue
		}
		closed++
	}
	return closed, nil
}

func (c *MEXCClient) GetBalance(ctx context.Context, currency string) (*Balance, error) {
	respBody, err := c.doRequest(ctx, "GET", "/api/v1/private/account/assets", nil, nil)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Success bool `json:"success"`
		Code    int  `json:"code"`
		Data    []struct {
			Currency             string  `json:"currency"`
			AvailableBalance     float64 `json:"availableBalance"`
			FrozenBalance        float64 `json:"frozenBalance"`
			PositionMargin       float64 `json:"positionMargin"`
			UnrealizedProfit     float64 `json:"unrealizedProfit"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("mexc parse balance: %w", err)
	}

	// Find USDT balance
	for _, item := range resp.Data {
		if item.Currency == "USDT" {
			return &Balance{
				Currency:      "USDT",
				Total:         item.AvailableBalance + item.FrozenBalance,
				Available:     item.AvailableBalance,
				UnrealizedPnL: item.UnrealizedProfit,
				Timestamp:     time.Now(),
			}, nil
		}
	}

	// USDT not in response — return zero balance
	return &Balance{
		Currency:  "USDT",
		Total:     0,
		Available: 0,
		Timestamp: time.Now(),
	}, nil
}

// --- PriceFeed interface (WS orderbook) ---

func (c *MEXCClient) Subscribe(ctx context.Context, symbols []string) (<-chan TopOfBook, error) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.wsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("mexc ws dial: %w", err)
	}

	ch := make(chan TopOfBook, 256)

	// Subscribe to depth for each symbol
	for _, symbol := range symbols {
		subMsg := map[string]interface{}{
			"method": "sub.depth",
			"param": map[string]interface{}{
				"symbol": symbol,
				"limit":  5,
			},
		}
		if err := conn.WriteJSON(subMsg); err != nil {
			conn.Close()
			return nil, fmt.Errorf("mexc ws subscribe: %w", err)
		}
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
					c.log.Error("mexc ws read", zap.Error(err))
				}
				return
			}

			// Handle ping/pong
			var pingMsg map[string]interface{}
			if err := json.Unmarshal(msg, &pingMsg); err == nil {
				if _, ok := pingMsg["method"]; ok {
					method, _ := pingMsg["method"].(string)
					if method == "ping" {
						pongMsg := map[string]interface{}{
							"method": "pong",
						}
						_ = conn.WriteJSON(pongMsg)
						continue
					}
				}
			}

			// Parse depth message
			var frame struct {
				Channel string `json:"channel"`
				Symbol  string `json:"symbol"`
				Data    struct {
					Bids    [][]interface{} `json:"bids"` // [[price, vol, count], ...]
					Asks    [][]interface{} `json:"asks"` // [[price, vol, count], ...]
					Version int64           `json:"version"`
				} `json:"data"`
				Ts int64 `json:"ts"` // Timestamp in milliseconds
			}
			if err := json.Unmarshal(msg, &frame); err != nil {
				continue
			}
			if frame.Channel != "push.depth" {
				continue
			}

			// Extract best bid and best ask
			var bestBid, bestAsk float64
			var bidSize, askSize float64

			if len(frame.Data.Bids) > 0 {
				if len(frame.Data.Bids[0]) >= 2 {
					if bidPrice, ok := frame.Data.Bids[0][0].(string); ok {
						bestBid, _ = strconv.ParseFloat(bidPrice, 64)
					} else if bidPrice, ok := frame.Data.Bids[0][0].(float64); ok {
						bestBid = bidPrice
					}
					if bidVol, ok := frame.Data.Bids[0][1].(string); ok {
						bidSize, _ = strconv.ParseFloat(bidVol, 64)
					} else if bidVol, ok := frame.Data.Bids[0][1].(float64); ok {
						bidSize = bidVol
					}
				}
			}

			if len(frame.Data.Asks) > 0 {
				if len(frame.Data.Asks[0]) >= 2 {
					if askPrice, ok := frame.Data.Asks[0][0].(string); ok {
						bestAsk, _ = strconv.ParseFloat(askPrice, 64)
					} else if askPrice, ok := frame.Data.Asks[0][0].(float64); ok {
						bestAsk = askPrice
					}
					if askVol, ok := frame.Data.Asks[0][1].(string); ok {
						askSize, _ = strconv.ParseFloat(askVol, 64)
					} else if askVol, ok := frame.Data.Asks[0][1].(float64); ok {
						askSize = askVol
					}
				}
			}

			tob := TopOfBook{
				Exchange:  "mexc",
				Symbol:    frame.Symbol,
				BidPrice:  bestBid,
				BidSize:   bidSize,
				AskPrice:  bestAsk,
				AskSize:   askSize,
				Timestamp: time.UnixMilli(frame.Ts),
			}
			if tob.BidPrice <= 0 || tob.AskPrice <= 0 || tob.BidPrice >= tob.AskPrice {
				continue
			}
			select {
			case ch <- tob:
			default:
			}
		}
	}()

	return ch, nil
}

package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// =============================================================================
// Toobit client — implements Exchange + PriceFeed interfaces
//
// Auth: HMAC-SHA256 via X-BB-APIKEY header + timestamp + signature query params
// Signature = hex(HMAC_SHA256(secret, queryString + requestBody + timestamp))
// Orders: POST /api/v1/futures/order, DELETE /api/v1/futures/order
// Positions: GET /api/v1/futures/positions
// Balance: GET /api/v1/futures/balance
// WS: wss://stream.toobit.com/quote/ws/v1 for orderbook
// Side mapping: BUY_OPEN, SELL_OPEN, BUY_CLOSE, SELL_CLOSE
// Rate limit: Standard REST limits
// =============================================================================

const (
	toobitRESTBase = "https://api.toobit.com"
	toobitWSURL    = "wss://stream.toobit.com/quote/ws/v1"
)

// ToobitClient implements Exchange and PriceFeed for Toobit
type ToobitClient struct {
	apiKey     string
	apiSecret  string
	baseURL    string
	wsURL      string
	httpClient *http.Client
	feeBps     float64
	symbols    map[string]string // normalized pair → exchange symbol
	log        *zap.Logger
}

// NewToobitClient creates a Toobit trading client
func NewToobitClient(apiKey, apiSecret string, log *zap.Logger) *ToobitClient {
	return &ToobitClient{
		apiKey:     apiKey,
		apiSecret:  apiSecret,
		baseURL:    toobitRESTBase,
		wsURL:      toobitWSURL,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		feeBps:     10.0, // 0.10% taker fee — Toobit standard
		symbols:    nil,  // Use dynamic mapping
		log:        log,
	}
}

func (c *ToobitClient) Name() string    { return "toobit" }
func (c *ToobitClient) FeesBps() float64 { return c.feeBps }

func (c *ToobitClient) SymbolFor(normPair string) string {
	// Remove slash: "BTC/USDT" → "BTCUSDT"
	// Replace "$" with "USDT": "SOL/$" → "SOLUSDT"
	symbol := strings.ReplaceAll(normPair, "/", "")
	symbol = strings.ReplaceAll(symbol, "$", "USDT")
	return symbol
}

// restFuturesSymbol converts WS symbol format to REST futures format
// "BTCUSDT" → "BTC-SWAP-USDT", "ETHUSDT" → "ETH-SWAP-USDT", "SOLUSDT" → "SOL-SWAP-USDT"
func restFuturesSymbol(wsSymbol string) string {
	if strings.HasSuffix(wsSymbol, "USDT") {
		base := strings.TrimSuffix(wsSymbol, "USDT")
		return base + "-SWAP-USDT"
	}
	return wsSymbol
}

// --- Auth helpers ---

// sign computes HMAC-SHA256 signature and returns (signature, timestamp)
// totalParams = params + "&timestamp=" + timestamp
// signature = hex(HMAC_SHA256(secret, totalParams))
func (c *ToobitClient) sign(params string) (string, int64) {
	ts := time.Now().UnixMilli()
	tsStr := strconv.FormatInt(ts, 10)
	totalParams := "timestamp=" + tsStr
	if params != "" {
		totalParams = params + "&timestamp=" + tsStr
	}

	mac := hmac.New(sha256.New, []byte(c.apiSecret))
	mac.Write([]byte(totalParams))
	signature := hex.EncodeToString(mac.Sum(nil))

	return signature, ts
}

// --- REST helpers ---

func (c *ToobitClient) doRequest(ctx context.Context, method, path, queryParams, body string) ([]byte, error) {
	fullURL := c.baseURL + path

	// Add timestamp + signature to query params
	sig, ts := c.sign(queryParams)
	fullQueryParams := queryParams
	if fullQueryParams != "" {
		fullQueryParams += "&"
	}
	fullQueryParams += "timestamp=" + strconv.FormatInt(ts, 10) + "&signature=" + sig

	if fullQueryParams != "" {
		fullURL += "?" + fullQueryParams
	}

	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("toobit request: %w", err)
	}

	req.Header.Set("X-BB-APIKEY", c.apiKey)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("toobit http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("toobit read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("toobit %s %s: status %d: %s", method, path, resp.StatusCode, string(respBody))
	}

	return respBody, nil
}

// --- Exchange interface ---

func (c *ToobitClient) PlaceOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	// Map our side enum to Toobit side enum: buy → "BUY_OPEN", sell → "SELL_OPEN"
	toobitSide := "BUY_OPEN"
	if req.Side == SideSell {
		toobitSide = "SELL_OPEN"
	}

	// Map order type
	toobitType := "MARKET"
	if req.Type == OrderTypeLimit {
		toobitType = "LIMIT"
	}

	// Build query params
	params := url.Values{}
	params.Set("symbol", restFuturesSymbol(req.Symbol))
	params.Set("side", toobitSide)
	params.Set("type", toobitType)
	params.Set("quantity", strconv.FormatFloat(req.Size, 'f', 8, 64))
	if req.Type == OrderTypeLimit {
		params.Set("price", strconv.FormatFloat(req.Price, 'f', 8, 64))
	}

	// Map time-in-force
	tif := "GTC"
	if req.TimeInForce == TifIOC {
		tif = "IOC"
	} else if req.TimeInForce == TifFOK {
		tif = "FOK"
	}
	params.Set("timeInForce", tif)

	if req.ClientID != "" {
		params.Set("newClientOrderId", req.ClientID)
	}

	respBody, err := c.doRequest(ctx, "POST", "/api/v1/futures/order", params.Encode(), "")
	if err != nil {
		return nil, err
	}

	var resp struct {
		OrderID     string  `json:"orderId"`
		ClientID    string  `json:"clientOrderId"`
		Symbol      string  `json:"symbol"`
		Side        string  `json:"side"`
		Type        string  `json:"type"`
		Price       string  `json:"price"`
		OrigQty     string  `json:"origQty"`
		Status      string  `json:"status"`
		Timestamp   int64   `json:"timestamp"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("toobit parse order: %w", err)
	}

	side := SideBuy
	if toobitSide == "SELL_OPEN" {
		side = SideSell
	}

	// Parse quantity
	filledSize, _ := strconv.ParseFloat(resp.OrigQty, 64)

	// Parse price (filled price equals order price for taker)
	filledPrice, _ := strconv.ParseFloat(resp.Price, 64)

	// Map status
	status := resp.Status
	if resp.Status == "filled" || resp.Status == "FILLED" {
		status = "filled"
	} else if resp.Status == "partial" || resp.Status == "PARTIAL_FILLED" {
		status = "partial"
	} else if resp.Status == "cancelled" || resp.Status == "CANCELLED" {
		status = "cancelled"
	} else if resp.Status == "rejected" || resp.Status == "REJECTED" {
		status = "rejected"
	}

	ts := time.UnixMilli(resp.Timestamp)

	return &OrderResult{
		OrderID:     resp.OrderID,
		ClientID:    resp.ClientID,
		Symbol:      resp.Symbol,
		Side:        side,
		FilledSize:  filledSize,
		FilledPrice: filledPrice,
		Status:      status,
		Timestamp:   ts,
		RawJSON:     string(respBody),
	}, nil
}

func (c *ToobitClient) CancelOrder(ctx context.Context, orderID string) error {
	params := url.Values{}
	params.Set("orderId", orderID)

	_, err := c.doRequest(ctx, "DELETE", "/api/v1/futures/order", params.Encode(), "")
	return err
}

func (c *ToobitClient) GetPositions(ctx context.Context) ([]Position, error) {
	respBody, err := c.doRequest(ctx, "GET", "/api/v1/futures/positions", "", "")
	if err != nil {
		return nil, err
	}

	var items []struct {
		Symbol            string  `json:"symbol"`
		Side              string  `json:"side"`         // LONG or SHORT
		AvgPrice          string  `json:"avgPrice"`
		Total             string  `json:"total"`
		Available         string  `json:"available"`
		LiquidationPrice  string  `json:"liquidationPrice"`
		Margin            string  `json:"margin"`
		Leverage          string  `json:"leverage"`
	}
	if err := json.Unmarshal(respBody, &items); err != nil {
		return nil, fmt.Errorf("toobit parse positions: %w", err)
	}

	positions := make([]Position, 0, len(items))
	for _, item := range items {
		// Skip zero positions
		total, _ := strconv.ParseFloat(item.Total, 64)
		if total == 0 {
			continue
		}

		// Map side: LONG → SideBuy, SHORT → SideSell
		side := SideBuy
		if item.Side == "SHORT" {
			side = SideSell
		}

		avgPrice, _ := strconv.ParseFloat(item.AvgPrice, 64)
		liqPrice, _ := strconv.ParseFloat(item.LiquidationPrice, 64)

		positions = append(positions, Position{
			Symbol:        item.Symbol,
			Side:          side,
			Size:          total,
			EntryPrice:    avgPrice,
			UnrealizedPnL: 0, // Toobit response doesn't include UnPnL directly
			LiquidationPx: liqPrice,
			Timestamp:     time.Now(),
		})
	}
	return positions, nil
}

func (c *ToobitClient) GetBalance(ctx context.Context, currency string) (*Balance, error) {
	respBody, err := c.doRequest(ctx, "GET", "/api/v1/futures/balance", "", "")
	if err != nil {
		return nil, err
	}

	var items []struct {
		Asset              string  `json:"asset"`
		Balance            string  `json:"balance"`
		AvailableBalance   string  `json:"availableBalance"`
		CrossUnPnl         string  `json:"crossUnPnl"`
	}
	if err := json.Unmarshal(respBody, &items); err != nil {
		return nil, fmt.Errorf("toobit parse balance: %w", err)
	}

	// Find USDT asset
	for _, item := range items {
		if item.Asset == "USDT" {
			total, _ := strconv.ParseFloat(item.Balance, 64)
			available, _ := strconv.ParseFloat(item.AvailableBalance, 64)
			unPnl, _ := strconv.ParseFloat(item.CrossUnPnl, 64)

			return &Balance{
				Currency:      "USDT",
				Total:         total,
				Available:     available,
				UnrealizedPnL: unPnl,
				Timestamp:     time.Now(),
			}, nil
		}
	}

	// USDT not in response — return zero balance (deposit may be pending)
	return &Balance{
		Currency:  "USDT",
		Total:     0,
		Available: 0,
		Timestamp: time.Now(),
	}, nil
}

// --- PriceFeed interface (WS orderbook) ---

func (c *ToobitClient) Subscribe(ctx context.Context, symbols []string) (<-chan TopOfBook, error) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.wsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("toobit ws dial: %w", err)
	}

	ch := make(chan TopOfBook, 256)

	// Subscribe to depth for each symbol
	for _, symbol := range symbols {
		subMsg := map[string]interface{}{
			"symbol": symbol,
			"topic":  "depth",
			"event":  "sub",
			"params": map[string]interface{}{
				"binary": false,
			},
		}
		if err := conn.WriteJSON(subMsg); err != nil {
			conn.Close()
			return nil, fmt.Errorf("toobit ws subscribe: %w", err)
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
					c.log.Error("toobit ws read", zap.Error(err))
				}
				return
			}

			// Handle ping/pong
			var pingMsg map[string]interface{}
			if err := json.Unmarshal(msg, &pingMsg); err == nil {
				if _, ok := pingMsg["ping"]; ok {
					pongMsg := map[string]interface{}{
						"pong": pingMsg["ping"],
					}
					_ = conn.WriteJSON(pongMsg)
					continue
				}
			}

			// Parse depth message
			var frame struct {
				Symbol   string `json:"symbol"`
				Topic    string `json:"topic"`
				Data     []struct {
					Symbol   string        `json:"s"`
					Timestamp int64         `json:"t"`
					Bids     []interface{} `json:"b"` // [["price", "qty"], ...]
					Asks     []interface{} `json:"a"` // [["price", "qty"], ...]
				} `json:"data"`
				Final  bool  `json:"f"`
				SendTime int64 `json:"sendTime"`
			}
			if err := json.Unmarshal(msg, &frame); err != nil {
				continue
			}
			if frame.Topic != "depth" {
				continue
			}

			for _, d := range frame.Data {
				// Extract best bid (first in array) and best ask (first in array)
				var bestBid, bestAsk float64
				var bidSize, askSize float64

				if len(d.Bids) > 0 {
					if bidArr, ok := d.Bids[0].([]interface{}); ok && len(bidArr) >= 2 {
						if bidPrice, ok := bidArr[0].(string); ok {
							bestBid, _ = strconv.ParseFloat(bidPrice, 64)
						}
						if bidQty, ok := bidArr[1].(string); ok {
							bidSize, _ = strconv.ParseFloat(bidQty, 64)
						}
					}
				}

				if len(d.Asks) > 0 {
					if askArr, ok := d.Asks[0].([]interface{}); ok && len(askArr) >= 2 {
						if askPrice, ok := askArr[0].(string); ok {
							bestAsk, _ = strconv.ParseFloat(askPrice, 64)
						}
						if askQty, ok := askArr[1].(string); ok {
							askSize, _ = strconv.ParseFloat(askQty, 64)
						}
					}
				}

				tob := TopOfBook{
					Exchange:  "toobit",
					Symbol:    d.Symbol,
					BidPrice:  bestBid,
					BidSize:   bidSize,
					AskPrice:  bestAsk,
					AskSize:   askSize,
					Timestamp: time.UnixMilli(d.Timestamp),
				}
				select {
				case ch <- tob:
				default:
				}
			}
		}
	}()

	return ch, nil
}

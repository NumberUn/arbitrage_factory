package main

import (
	"bytes"
	"compress/gzip"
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

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)


// =============================================================================
// BingX client — implements Exchange + PriceFeed interfaces
//
// Auth: HMAC-SHA256 via X-BX-APIKEY header + timestamp + signature query params
// Signature = hex(HMAC_SHA256(secret, queryString))
// Orders: POST /openApi/swap/v2/trade/order
// Cancel: DELETE /openApi/swap/v2/trade/order
// Positions: GET /openApi/swap/v2/user/positions
// Balance: GET /openApi/swap/v2/user/balance
// ExchangeInfo: GET /openApi/swap/v2/quote/contracts
// WS: wss://open-api-swap.bingx.com/swap-market for orderbook
// Side mapping: BUY/SELL
// positionSide: BOTH (one-way mode)
// Symbol format: BTC-USDT (hyphen-separated)
// =============================================================================

const (
	bingxRESTBase = "https://open-api.bingx.com"
	bingxWSURL    = "wss://open-api-swap.bingx.com/swap-market"
)

// BingXInstrumentInfo holds contract specifications
type BingXInstrumentInfo struct {
	Symbol              string
	TradeMinQuantity    float64 // Minimum quantity for a trade
	QuantityPrecision   int
	PricePrecision      int
}

// BingXClient implements Exchange and PriceFeed for BingX
type BingXClient struct {
	apiKey       string
	apiSecret    string
	baseURL      string
	wsURL        string
	httpClient   *http.Client
	feeBps       float64
	symbols      map[string]string // normalized pair → exchange symbol
	instruments  map[string]BingXInstrumentInfo // REST symbol → contract info
	log          *zap.Logger
}

// NewBingXClient creates a BingX trading client
func NewBingXClient(apiKey, apiSecret string, log *zap.Logger) *BingXClient {
	return &BingXClient{
		apiKey:      apiKey,
		apiSecret:   apiSecret,
		baseURL:     bingxRESTBase,
		wsURL:       bingxWSURL,
		httpClient:  &http.Client{Timeout: 10 * time.Second},
		feeBps:      5.0, // 0.05% taker fee — BingX standard
		symbols: map[string]string{
			"BTC/$": "BTC-USDT",
			"ETH/$": "ETH-USDT",
			"SOL/$": "SOL-USDT",
		},
		instruments: make(map[string]BingXInstrumentInfo),
		log:         log,
	}
}

func (c *BingXClient) Name() string    { return "bingx" }
func (c *BingXClient) FeesBps() float64 { return c.feeBps }

func (c *BingXClient) MinBaseQty(symbol string) float64 {
	if info, ok := c.instruments[symbol]; ok {
		return info.TradeMinQuantity
	}
	return 0
}

// GetInstrumentMeta fetches instrument constraints for the given symbol.
// Endpoint: GET https://open-api.bingx.com/openApi/swap/v2/quote/contracts
// Response (live, BTC-USDT):
//   { "code":0, "data":[{"symbol":"BTC-USDT", "size":"0.0001",
//     "quantityPrecision":4, "pricePrecision":1,
//     "tradeMinQuantity":0.0001, "tradeMinUSDT":2, ... }] }
//
// BingX does NOT publish tickSize / lotStep directly. We derive:
//   lot_step = 10^-quantityPrecision  (e.g. precision=4 → 0.0001)
//   tick_size = 10^-pricePrecision    (e.g. precision=1 → 0.1)
// MinQty is tradeMinQuantity (base units). MinNotionalUSD is tradeMinUSDT.
// MaxQty is not exposed → 0 (no max).
func (c *BingXClient) GetInstrumentMeta(ctx context.Context, symbol string) (InstrumentMeta, error) {
	fullURL := c.baseURL + "/openApi/swap/v2/quote/contracts"
	req, err := http.NewRequestWithContext(ctx, "GET", fullURL, nil)
	if err != nil {
		return InstrumentMeta{}, fmt.Errorf("bingx contracts request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return InstrumentMeta{}, fmt.Errorf("bingx contracts http: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return InstrumentMeta{}, fmt.Errorf("bingx contracts read: %w", err)
	}
	if resp.StatusCode >= 400 {
		return InstrumentMeta{}, fmt.Errorf("bingx contracts status %d: %s", resp.StatusCode, string(body))
	}
	var contractResp struct {
		Code int `json:"code"`
		Data []struct {
			Symbol            string      `json:"symbol"`
			QuantityPrecision int         `json:"quantityPrecision"`
			PricePrecision    int         `json:"pricePrecision"`
			TradeMinQuantity  json.Number `json:"tradeMinQuantity"`
			TradeMinUSDT      json.Number `json:"tradeMinUSDT"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &contractResp); err != nil {
		return InstrumentMeta{}, fmt.Errorf("bingx contracts parse: %w", err)
	}
	for _, contract := range contractResp.Data {
		if contract.Symbol != symbol {
			continue
		}
		minQty, _ := contract.TradeMinQuantity.Float64()
		minUSDT, _ := contract.TradeMinUSDT.Float64()
		lotStep := math.Pow(10, -float64(contract.QuantityPrecision))
		tickSize := math.Pow(10, -float64(contract.PricePrecision))
		return InstrumentMeta{
			Symbol:         symbol,
			MinNotionalUSD: minUSDT,
			MinQty:         minQty,
			LotStep:        lotStep,
			TickSize:       tickSize,
			MaxQty:         0,
		}, nil
	}
	return InstrumentMeta{}, fmt.Errorf("bingx: instrument %s not found", symbol)
}

func (c *BingXClient) SymbolFor(normPair string) string {
	// Check predefined mappings first
	if symbol, ok := c.symbols[normPair]; ok {
		return symbol
	}
	// Fallback: "SOL/$" → "SOL-USDT"
	symbol := strings.ReplaceAll(normPair, "$", "USDT")
	symbol = strings.ReplaceAll(symbol, "/", "-")
	return symbol
}

// Init fetches contract info from BingX and populates the instrument cache
func (c *BingXClient) Init(ctx context.Context) error {
	fullURL := c.baseURL + "/openApi/swap/v2/quote/contracts"

	req, err := http.NewRequestWithContext(ctx, "GET", fullURL, nil)
	if err != nil {
		return fmt.Errorf("bingx contracts request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("bingx contracts http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("bingx contracts read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		c.log.Warn("bingx contracts status error",
			zap.Int("status", resp.StatusCode),
			zap.String("body", string(respBody)),
		)
		return nil
	}

	var contractResp struct {
		Code int `json:"code"`
		Data []struct {
			Symbol            string `json:"symbol"`
			TradeMinQuantity  json.Number `json:"tradeMinQuantity"`
			QuantityPrecision int    `json:"quantityPrecision"`
			PricePrecision    int    `json:"pricePrecision"`
		} `json:"data"`
	}

	if err := json.Unmarshal(respBody, &contractResp); err != nil {
		c.log.Warn("bingx contracts parse error", zap.Error(err))
		return nil
	}

	if contractResp.Code != 0 {
		c.log.Warn("bingx contracts error",
			zap.Int("code", contractResp.Code),
		)
		return nil
	}

	for _, contract := range contractResp.Data {
		minQty, _ := contract.TradeMinQuantity.Float64()
		info := BingXInstrumentInfo{
			Symbol:            contract.Symbol,
			TradeMinQuantity:  minQty,
			QuantityPrecision: contract.QuantityPrecision,
			PricePrecision:    contract.PricePrecision,
		}
		c.instruments[contract.Symbol] = info
	}

	c.log.Info("bingx contracts loaded", zap.Int("count", len(c.instruments)))
	return nil
}

// --- Auth helpers ---

// sign computes HMAC-SHA256 signature
// signature = hex(HMAC_SHA256(secret, queryString))
// queryString includes timestamp
func (c *BingXClient) sign(params string) (string, int64) {
	ts := time.Now().UnixMilli()
	tsStr := strconv.FormatInt(ts, 10)

	// Build query string with timestamp
	queryString := params
	if queryString != "" {
		queryString += "&"
	}
	queryString += "timestamp=" + tsStr

	mac := hmac.New(sha256.New, []byte(c.apiSecret))
	mac.Write([]byte(queryString))
	signature := hex.EncodeToString(mac.Sum(nil))

	return signature, ts
}

// --- REST helpers ---

func (c *BingXClient) doRequest(ctx context.Context, method, path, queryParams, body string) ([]byte, error) {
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
		return nil, fmt.Errorf("bingx request: %w", err)
	}

	req.Header.Set("X-BX-APIKEY", c.apiKey)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("bingx http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("bingx read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("bingx %s %s: status %d: %s", method, path, resp.StatusCode, string(respBody))
	}

	// Check BingX-specific error code in response
	var errResp struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if err := json.Unmarshal(respBody, &errResp); err == nil && errResp.Code != 0 {
		return nil, fmt.Errorf("bingx %s %s: code %d: %s", method, path, errResp.Code, errResp.Msg)
	}

	return respBody, nil
}

// --- Exchange interface ---

func (c *BingXClient) PlaceOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	// Enforce minimum order quantity from contract metadata
	if info, ok := c.instruments[req.Symbol]; ok && info.TradeMinQuantity > 0 {
		if req.Size < info.TradeMinQuantity {
			return nil, fmt.Errorf("bingx place order: qty %.8f is below minimum %.8f for %s",
				req.Size, info.TradeMinQuantity, req.Symbol)
		}
	}

	// Map our side enum to BingX side: buy → "BUY", sell → "SELL"
	bingxSide := "BUY"
	if req.Side == SideSell {
		bingxSide = "SELL"
	}

	// Map order type
	bingxType := "LIMIT"
	if req.Type == OrderTypeMarket {
		bingxType = "MARKET"
	}

	// Build query string manually (no url.Values.Encode) to avoid percent-encoding
	// characters like '-' in "BTC-USDT" that BingX does not expect encoded.
	quantity := strconv.FormatFloat(req.Size, 'f', -1, 64)
	queryParts := []string{
		"symbol=" + req.Symbol,
		"side=" + bingxSide,
		"type=" + bingxType,
		"quantity=" + quantity,
	}

	// Only add price for limit orders
	if req.Type == OrderTypeLimit {
		queryParts = append(queryParts, "price="+strconv.FormatFloat(req.Price, 'f', -1, 64))
	}

	// positionSide for Hedge mode:
	// Open long:  BUY  + LONG    Close long:  SELL + LONG
	// Open short: SELL + SHORT   Close short: BUY  + SHORT
	// ReduceOnly flips the logic: SELL(close long)→LONG, BUY(close short)→SHORT
	if req.ReduceOnly {
		if req.Side == SideSell {
			queryParts = append(queryParts, "positionSide=LONG") // closing a long
		} else {
			queryParts = append(queryParts, "positionSide=SHORT") // closing a short
		}
	} else {
		if req.Side == SideBuy {
			queryParts = append(queryParts, "positionSide=LONG") // opening a long
		} else {
			queryParts = append(queryParts, "positionSide=SHORT") // opening a short
		}
	}

	if req.ClientID != "" {
		queryParts = append(queryParts, "clientOrderId="+req.ClientID)
	}

	rawQuery := strings.Join(queryParts, "&")
	respBody, err := c.doRequest(ctx, "POST", "/openApi/swap/v2/trade/order", rawQuery, "")
	if err != nil {
		return nil, fmt.Errorf("bingx place order: %w", err)
	}

	type orderResp struct {
		Code int `json:"code"`
		Data struct {
			Order struct {
				OrderID     json.Number `json:"orderId"`
				ClientID    string `json:"clientOrderId"`
				Symbol      string `json:"symbol"`
				Side        string `json:"side"`
				AvgPrice    string `json:"avgPrice"`
				ExecutedQty string `json:"executedQty"`
				Status      string `json:"status"`
				Timestamp   int64  `json:"timestamp"`
			} `json:"order"`
		} `json:"data"`
	}
	var resp orderResp
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse order: %w", err)
	}

	if resp.Code != 0 {
		return nil, fmt.Errorf("bingx order error: code %d", resp.Code)
	}

	order := resp.Data.Order
	side := SideBuy
	if bingxSide == "SELL" {
		side = SideSell
	}

	filledSize, _ := strconv.ParseFloat(order.ExecutedQty, 64)
	filledPrice, _ := strconv.ParseFloat(order.AvgPrice, 64)

	// Map status: BingX returns FILLED, NEW, PENDING, PARTIALLY_FILLED, CANCELLED, FAILED
	status := strings.ToLower(order.Status)
	if status == "filled" || status == "FILLED" {
		status = "filled"
	} else if status == "partially_filled" || status == "PARTIALLY_FILLED" {
		status = "partial"
	} else if status == "cancelled" || status == "CANCELLED" {
		status = "cancelled"
	} else if status == "failed" || status == "FAILED" {
		status = "rejected"
	}

	ts := time.UnixMilli(order.Timestamp)

	return &OrderResult{
		OrderID:     order.OrderID.String(),
		ClientID:    order.ClientID,
		Symbol:      order.Symbol,
		Side:        side,
		FilledSize:  filledSize,
		FilledPrice: filledPrice,
		Status:      status,
		Timestamp:   ts,
		RawJSON:     string(respBody),
	}, nil
}

func (c *BingXClient) CancelOrder(ctx context.Context, orderID string) error {
	_, err := c.doRequest(ctx, "DELETE", "/openApi/swap/v2/trade/order", "orderId="+orderID, "")
	return err
}

func (c *BingXClient) GetPositions(ctx context.Context) ([]Position, error) {
	respBody, err := c.doRequest(ctx, "GET", "/openApi/swap/v2/user/positions", "", "")
	if err != nil {
		return nil, fmt.Errorf("bingx get positions: %w", err)
	}

	type posResp struct {
		Code int `json:"code"`
		Data []struct {
			Symbol        string `json:"symbol"`
			PositionSide  string `json:"positionSide"`
			PositionAmt   string `json:"positionAmt"`
			AvgPrice      string `json:"avgPrice"`
			UnrealizedProfit string `json:"unrealizedProfit"`
		} `json:"data"`
	}
	var resp posResp
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse positions: %w", err)
	}

	if resp.Code != 0 {
		return nil, fmt.Errorf("bingx positions error: code %d", resp.Code)
	}

	positions := make([]Position, 0)
	for _, item := range resp.Data {
		posAmt, _ := strconv.ParseFloat(item.PositionAmt, 64)

		// Skip zero positions
		if posAmt == 0 {
			continue
		}

		// In hedge mode, positionSide is "LONG" or "SHORT" explicitly.
		// In one-way mode, positionSide is "BOTH" and sign of positionAmt determines direction.
		// Use positionSide when available, fall back to sign of positionAmt.
		side := SideBuy
		if item.PositionSide == "SHORT" {
			side = SideSell
		} else if item.PositionSide == "BOTH" || item.PositionSide == "" {
			// One-way mode: use sign
			if posAmt < 0 {
				side = SideSell
			}
		}
		posAmt = math.Abs(posAmt) // Always store as positive size

		avgPrice, _ := strconv.ParseFloat(item.AvgPrice, 64)
		unrealizedProfit, _ := strconv.ParseFloat(item.UnrealizedProfit, 64)

		positions = append(positions, Position{
			Symbol:        item.Symbol,
			Side:          side,
			Size:          posAmt,
			EntryPrice:    avgPrice,
			UnrealizedPnL: unrealizedProfit,
			LiquidationPx: 0, // BingX doesn't return liquidation price in this endpoint
			Timestamp:     time.Now(),
		})
	}
	return positions, nil
}

func (c *BingXClient) GetBalance(ctx context.Context, currency string) (*Balance, error) {
	respBody, err := c.doRequest(ctx, "GET", "/openApi/swap/v2/user/balance", "", "")
	if err != nil {
		return nil, fmt.Errorf("bingx get balance: %w", err)
	}

	type balResp struct {
		Code int `json:"code"`
		Data struct {
			Balance struct {
				Balance          string `json:"balance"`
				AvailableMargin  string `json:"availableMargin"`
				UnrealizedProfit string `json:"unrealizedProfit"`
			} `json:"balance"`
		} `json:"data"`
	}
	var resp balResp
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse balance: %w", err)
	}

	if resp.Code != 0 {
		return nil, fmt.Errorf("bingx balance error: code %d", resp.Code)
	}

	total, _ := strconv.ParseFloat(resp.Data.Balance.Balance, 64)
	available, _ := strconv.ParseFloat(resp.Data.Balance.AvailableMargin, 64)
	unrealizedProfit, _ := strconv.ParseFloat(resp.Data.Balance.UnrealizedProfit, 64)

	return &Balance{
		Currency:      "USDT",
		Total:         total,
		Available:     available,
		UnrealizedPnL: unrealizedProfit,
		Timestamp:     time.Now(),
	}, nil
}

func (c *BingXClient) CloseAllPositions(ctx context.Context) (int, error) {
	positions, err := c.GetPositions(ctx)
	if err != nil {
		return 0, fmt.Errorf("bingx get positions: %w", err)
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
		_, err := c.PlaceOrder(ctx, req)
		if err != nil {
			c.log.Error("close position failed", zap.String("symbol", pos.Symbol), zap.Error(err))
			continue
		}
		closed++
	}
	return closed, nil
}

// --- PriceFeed interface (WS orderbook) ---

func (c *BingXClient) Subscribe(ctx context.Context, symbols []string) (<-chan TopOfBook, error) {
	ch := make(chan TopOfBook, 256)

	go func() {
		defer close(ch)
		backoff := time.Second
		for {
			if ctx.Err() != nil {
				return
			}
			conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.wsURL, nil)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				c.log.Error("bingx ws dial", zap.Error(err), zap.Duration("retry_in", backoff))
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < 30*time.Second {
					backoff *= 2
				}
				continue
			}
			backoff = time.Second // reset on successful connect

			// Subscribe to depth for each symbol
			subErr := false
			for _, symbol := range symbols {
				subMsg := map[string]interface{}{
					"id":       "1",
					"reqType":  "sub",
					"dataType": symbol + "@depth5@100ms",
				}
				if err := conn.WriteJSON(subMsg); err != nil {
					c.log.Error("bingx ws subscribe", zap.Error(err))
					subErr = true
					break
				}
			}
			if subErr {
				conn.Close()
				continue
			}

			c.log.Info("bingx ws connected", zap.Strings("symbols", symbols))

			// inner read loop
			for {
				select {
				case <-ctx.Done():
					conn.Close()
					return
				default:
				}

				_, msg, err := conn.ReadMessage()
				if err != nil {
					if ctx.Err() == nil {
						c.log.Error("bingx ws read", zap.Error(err))
					}
					conn.Close()
					break
				}

				// BingX compresses all WS messages with gzip
				reader, gzErr := gzip.NewReader(bytes.NewReader(msg))
				if gzErr == nil {
					decompressed, readErr := io.ReadAll(reader)
					reader.Close()
					if readErr == nil {
						msg = decompressed
					}
				}
				// If gzip fails, msg is used as-is (may be uncompressed)

				// Handle ping — BingX sends "Ping" text, expects "Pong"
				if string(msg) == "Ping" {
					conn.WriteMessage(websocket.TextMessage, []byte("Pong"))
					continue
				}

				// Parse depth message
				var frame struct {
					Code     int    `json:"code"`
					DataType string `json:"dataType"`
					Data     struct {
						Bids [][]interface{} `json:"bids"` // [["price", "qty"], ...]
						Asks [][]interface{} `json:"asks"` // [["price", "qty"], ...]
					} `json:"data"`
				}
				if err := json.Unmarshal(msg, &frame); err != nil {
					continue
				}

				if frame.Code != 0 || frame.DataType == "" {
					continue
				}

				// Extract symbol from dataType: "BTC-USDT@depth5@100ms" → "BTC-USDT"
				parts := strings.Split(frame.DataType, "@")
				if len(parts) < 1 {
					continue
				}
				symbol := parts[0]

				// Extract best bid and ask
				var bestBid, bestAsk float64
				var bidSize, askSize float64

				if len(frame.Data.Bids) > 0 {
					if len(frame.Data.Bids[0]) >= 2 {
						if bidPrice, ok := frame.Data.Bids[0][0].(string); ok {
							bestBid, _ = strconv.ParseFloat(bidPrice, 64)
						} else if bidPrice, ok := frame.Data.Bids[0][0].(float64); ok {
							bestBid = bidPrice
						}
						if bidQty, ok := frame.Data.Bids[0][1].(string); ok {
							bidSize, _ = strconv.ParseFloat(bidQty, 64)
						} else if bidQty, ok := frame.Data.Bids[0][1].(float64); ok {
							bidSize = bidQty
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
						if askQty, ok := frame.Data.Asks[0][1].(string); ok {
							askSize, _ = strconv.ParseFloat(askQty, 64)
						} else if askQty, ok := frame.Data.Asks[0][1].(float64); ok {
							askSize = askQty
						}
					}
				}

				tob := TopOfBook{
					Exchange:  "bingx",
					Symbol:    symbol,
					BidPrice:  bestBid,
					BidSize:   bidSize,
					AskPrice:  bestAsk,
					AskSize:   askSize,
					Timestamp: time.Now(),
				}
				if tob.BidPrice <= 0 || tob.AskPrice <= 0 || tob.BidPrice >= tob.AskPrice {
					continue
				}
				select {
				case ch <- tob:
				default:
				}
			}
			// if here: inner loop broke due to error, outer loop will reconnect
			if ctx.Err() != nil {
				return
			}
		}
	}()

	return ch, nil
}

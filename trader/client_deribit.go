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
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// =============================================================================
// Deribit client — implements Exchange + PriceFeed interfaces
//
// Auth: HMAC-SHA256 via Authorization header (REST) or JSON-RPC (WS)
// Orders: /api/v2/private/buy, /api/v2/private/sell
// Positions: /api/v2/private/get_positions
// Balance: /api/v2/private/get_account_summaries
// WS: wss://www.deribit.com/ws/api/v2 for orderbook + auth
// =============================================================================

const (
	deribitRESTBase = "https://www.deribit.com/api/v2"
	deribitWSURL    = "wss://www.deribit.com/ws/api/v2"
)

// DeribitClient implements Exchange and PriceFeed for Deribit
type DeribitClient struct {
	apiKey    string
	apiSecret string
	httpClient *http.Client
	feeBps    float64
	symbols   map[string]string // normalized pair → exchange symbol
	log       *zap.Logger
}

// NewDeribitClient creates a Deribit trading client
func NewDeribitClient(apiKey, apiSecret string, feeBps float64, symbols map[string]string, log *zap.Logger) *DeribitClient {
	if symbols == nil {
		symbols = map[string]string{
			"BTC/$": "BTC-PERPETUAL",
			"ETH/$": "ETH-PERPETUAL",
			"SOL/$": "SOL_USDC-PERPETUAL",
		}
	}
	return &DeribitClient{
		apiKey:    apiKey,
		apiSecret: apiSecret,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		feeBps:    feeBps,
		symbols:   symbols,
		log:       log,
	}
}

func (d *DeribitClient) Name() string             { return "deribit" }
func (d *DeribitClient) FeesBps() float64          { return d.feeBps }
func (d *DeribitClient) MinBaseQty(_ string) float64 { return 0 }

// GetInstrumentMeta is a stub for Deribit. The pre-flight validator (T-067)
// only requires implementations for the four exchanges that participate in
// the live arbitrage path (Toobit, BingX, BitMEX, dYdX). If Deribit is ever
// re-enabled, replace this with a call to /api/v2/public/get_instrument.
func (d *DeribitClient) GetInstrumentMeta(_ context.Context, symbol string) (InstrumentMeta, error) {
	return InstrumentMeta{}, fmt.Errorf("deribit: GetInstrumentMeta not implemented")
}

func (d *DeribitClient) SymbolFor(normPair string) string {
	if s, ok := d.symbols[normPair]; ok {
		return s
	}
	// Fallback: "SOL/$" → "SOL_USDC-PERPETUAL"
	base := strings.TrimSuffix(normPair, "/$")
	return base + "_USDC-PERPETUAL"
}

// --- Auth helpers ---

// deribitSign computes HMAC-SHA256 signature for REST requests
// Signature string: timestamp + "\n" + nonce + "\n" + data
// data = verb + " " + path + "?" + query + "\n" + body + "\n"
func (d *DeribitClient) deribitSign(timestamp int64, nonce string, verb, path, query, body string) string {
	data := verb + " " + path
	if query != "" {
		data += "?" + query
	}
	data += "\n" + body + "\n"

	sigPayload := strconv.FormatInt(timestamp, 10) + "\n" + nonce + "\n" + data
	mac := hmac.New(sha256.New, []byte(d.apiSecret))
	mac.Write([]byte(sigPayload))
	return hex.EncodeToString(mac.Sum(nil))
}

func (d *DeribitClient) authHeader(verb, path, query, body string) string {
	ts := time.Now().UnixMilli()
	nonce := strconv.FormatInt(ts, 10) // Use timestamp as nonce
	sig := d.deribitSign(ts, nonce, verb, path, query, body)
	return fmt.Sprintf("deri-hmac-sha256 id=%s,ts=%d,nonce=%s,sig=%s",
		d.apiKey, ts, nonce, sig)
}

// --- REST helpers ---

func (d *DeribitClient) doPrivate(ctx context.Context, verb, path string, params map[string]string) (json.RawMessage, error) {
	query := ""
	if params != nil {
		parts := make([]string, 0, len(params))
		for k, v := range params {
			parts = append(parts, k+"="+v)
		}
		query = strings.Join(parts, "&")
	}

	url := deribitRESTBase + path
	if query != "" {
		url += "?" + query
	}

	req, err := http.NewRequestWithContext(ctx, verb, url, nil)
	if err != nil {
		return nil, fmt.Errorf("deribit request: %w", err)
	}
	req.Header.Set("Authorization", d.authHeader(verb, "/api/v2"+path, query, ""))

	resp, err := d.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("deribit http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("deribit read body: %w", err)
	}

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("deribit %s %s: status %d: %s", verb, path, resp.StatusCode, string(respBody))
	}

	var rpcResp struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(respBody, &rpcResp); err != nil {
		return nil, fmt.Errorf("deribit parse: %w", err)
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("deribit error %d: %s", rpcResp.Error.Code, rpcResp.Error.Message)
	}

	return rpcResp.Result, nil
}

// --- Exchange interface ---

func (d *DeribitClient) PlaceOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	// Deribit uses /private/buy or /private/sell
	var path string
	if req.Side == SideBuy {
		path = "/private/buy"
	} else {
		path = "/private/sell"
	}

	params := map[string]string{
		"instrument_name": req.Symbol,
		"amount":          fmt.Sprintf("%f", req.Size),
		"type":            string(req.Type),
	}
	if req.Type == OrderTypeLimit {
		params["price"] = fmt.Sprintf("%f", req.Price)
	}
	if req.TimeInForce != "" {
		params["time_in_force"] = string(req.TimeInForce)
	}
	if req.ReduceOnly {
		params["reduce_only"] = "true"
	}
	if req.ClientID != "" {
		params["label"] = req.ClientID
	}

	raw, err := d.doPrivate(ctx, "GET", path, params)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Order struct {
			OrderID   string  `json:"order_id"`
			Label     string  `json:"label"`
			Direction string  `json:"direction"`
			Amount    float64 `json:"amount"`
			AvgPrice  float64 `json:"average_price"`
			FilledAmt float64 `json:"filled_amount"`
			State     string  `json:"order_state"` // "filled", "open", "cancelled", "rejected"
			Commission float64 `json:"commission"`
		} `json:"order"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("deribit parse order: %w", err)
	}

	status := resp.Order.State
	if status == "open" {
		status = "partial"
	}

	return &OrderResult{
		OrderID:     resp.Order.OrderID,
		ClientID:    resp.Order.Label,
		Symbol:      req.Symbol,
		Side:        req.Side,
		FilledSize:  resp.Order.FilledAmt,
		FilledPrice: resp.Order.AvgPrice,
		Status:      status,
		Fee:         resp.Order.Commission,
		Timestamp:   time.Now(),
		RawJSON:     string(raw),
	}, nil
}

func (d *DeribitClient) CancelOrder(ctx context.Context, orderID string) error {
	_, err := d.doPrivate(ctx, "GET", "/private/cancel", map[string]string{
		"order_id": orderID,
	})
	return err
}

func (d *DeribitClient) GetPositions(ctx context.Context) ([]Position, error) {
	raw, err := d.doPrivate(ctx, "GET", "/private/get_positions", map[string]string{
		"currency": "any",
	})
	if err != nil {
		return nil, err
	}

	var items []struct {
		InstrumentName string  `json:"instrument_name"`
		Direction      string  `json:"direction"` // "buy" or "sell"
		Size           float64 `json:"size"`
		AvgPrice       float64 `json:"average_price"`
		FloatingPnL    float64 `json:"floating_profit_loss"`
		EstLiqPrice    float64 `json:"estimated_liquidation_price"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("deribit parse positions: %w", err)
	}

	positions := make([]Position, 0, len(items))
	for _, item := range items {
		if item.Size == 0 {
			continue
		}
		side := SideBuy
		if item.Direction == "sell" {
			side = SideSell
		}
		positions = append(positions, Position{
			Symbol:        item.InstrumentName,
			Side:          side,
			Size:          item.Size,
			EntryPrice:    item.AvgPrice,
			UnrealizedPnL: item.FloatingPnL,
			LiquidationPx: item.EstLiqPrice,
			Timestamp:     time.Now(),
		})
	}
	return positions, nil
}

func (d *DeribitClient) CloseAllPositions(ctx context.Context) (int, error) {
	positions, err := d.GetPositions(ctx)
	if err != nil {
		return 0, fmt.Errorf("deribit get positions: %w", err)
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
		if _, err := d.PlaceOrder(ctx, req); err != nil {
			d.log.Error("close position failed", zap.String("symbol", pos.Symbol), zap.Error(err))
			continue
		}
		closed++
	}
	return closed, nil
}

func (d *DeribitClient) GetBalance(ctx context.Context, currency string) (*Balance, error) {
	raw, err := d.doPrivate(ctx, "GET", "/private/get_account_summary", map[string]string{
		"currency": currency,
	})
	if err != nil {
		return nil, err
	}

	var acct struct {
		Currency      string  `json:"currency"`
		Equity        float64 `json:"equity"`
		AvailableFunds float64 `json:"available_funds"`
		UnrealizedPnL float64 `json:"session_upl"`
	}
	if err := json.Unmarshal(raw, &acct); err != nil {
		return nil, fmt.Errorf("deribit parse balance: %w", err)
	}

	return &Balance{
		Currency:      acct.Currency,
		Total:         acct.Equity,
		Available:     acct.AvailableFunds,
		UnrealizedPnL: acct.UnrealizedPnL,
		Timestamp:     time.Now(),
	}, nil
}

// --- PriceFeed interface (WS orderbook) ---

func (d *DeribitClient) Subscribe(ctx context.Context, symbols []string) (<-chan TopOfBook, error) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, deribitWSURL, nil)
	if err != nil {
		return nil, fmt.Errorf("deribit ws dial: %w", err)
	}

	ch := make(chan TopOfBook, 256)

	// Build subscription channels: "book.{instrument}.none.1.100ms"
	channels := make([]string, len(symbols))
	for i, sym := range symbols {
		channels[i] = "book." + sym + ".none.1.100ms"
	}

	// Subscribe message (public, no auth needed for orderbook)
	subMsg := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "public/subscribe",
		"params": map[string]interface{}{
			"channels": channels,
		},
	}
	if err := conn.WriteJSON(subMsg); err != nil {
		conn.Close()
		return nil, fmt.Errorf("deribit ws subscribe: %w", err)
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
					d.log.Error("deribit ws read", zap.Error(err))
				}
				return
			}

			var frame struct {
				Method string `json:"method"`
				Params struct {
					Channel string          `json:"channel"`
					Data    json.RawMessage `json:"data"`
				} `json:"params"`
			}
			if err := json.Unmarshal(msg, &frame); err != nil {
				continue
			}
			if frame.Method != "subscription" {
				continue
			}

			// Parse book data
			var book struct {
				InstrumentName string      `json:"instrument_name"`
				Bids           [][]float64 `json:"bids"` // [[price, amount], ...]
				Asks           [][]float64 `json:"asks"`
				Timestamp      int64       `json:"timestamp"`
			}
			if err := json.Unmarshal(frame.Params.Data, &book); err != nil {
				d.log.Warn("deribit ws parse book", zap.Error(err))
				continue
			}

			tob := TopOfBook{
				Exchange:  "deribit",
				Symbol:    book.InstrumentName,
				Timestamp: time.UnixMilli(book.Timestamp),
			}
			if len(book.Bids) > 0 {
				tob.BidPrice = book.Bids[0][0]
				tob.BidSize = book.Bids[0][1]
			}
			if len(book.Asks) > 0 {
				tob.AskPrice = book.Asks[0][0]
				tob.AskSize = book.Asks[0][1]
			}

			if tob.BidPrice <= 0 || tob.AskPrice <= 0 || tob.BidPrice >= tob.AskPrice {
				continue
			}
			select {
			case ch <- tob:
			default:
				// Drop if consumer is slow
			}
		}
	}()

	return ch, nil
}

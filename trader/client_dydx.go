package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// =============================================================================
// dYdX v4 client — implements Exchange + PriceFeed interfaces
//
// dYdX v4 is a Cosmos-based L1. Order placement requires signing Cosmos
// transactions (MsgPlaceOrder). For this initial version, we use:
//   - Indexer REST for positions/balances/fills
//   - Indexer WS for orderbook streaming
//   - Order placement via the v4-client library (to be integrated)
//
// The order placement is stubbed as an HTTP call to a local order-relay
// service that wraps the Cosmos SDK signing. This keeps the trader module
// dependency-light while we build out the full integration.
//
// Indexer REST: https://indexer.dydx.trade/v4
// Indexer WS: wss://indexer.dydx.trade/v4/ws
// =============================================================================

const (
	dydxIndexerREST = "https://indexer.dydx.trade/v4"
	dydxIndexerWS   = "wss://indexer.dydx.trade/v4/ws"
)

// DYDXClient implements Exchange and PriceFeed for dYdX v4
type DYDXClient struct {
	// For order placement — address + mnemonic used by local signer
	address    string // dydx1... bech32 address
	subaccount int    // subaccount number (usually 0)

	// Optional: URL of a local order-relay service that signs & broadcasts
	// Cosmos transactions. If empty, PlaceOrder returns an error.
	orderRelayURL string

	httpClient  *http.Client
	feeBps      float64
	symbols     map[string]string // normalized pair → dYdX market ticker
	log         *zap.Logger
	orderMarkets sync.Map          // orderID (string) → market ticker (string)
}

// NewDYDXClient creates a dYdX v4 trading client
func NewDYDXClient(address string, subaccount int, orderRelayURL string, feeBps float64, symbols map[string]string, log *zap.Logger) *DYDXClient {
	if symbols == nil {
		symbols = map[string]string{
			"BTC/$": "BTC-USD",
			"ETH/$": "ETH-USD",
			"SOL/$": "SOL-USD",
		}
	}
	return &DYDXClient{
		address:       address,
		subaccount:    subaccount,
		orderRelayURL: orderRelayURL,
		httpClient:    &http.Client{Timeout: 10 * time.Second},
		feeBps:        feeBps,
		symbols:       symbols,
		log:           log,
	}
}

func (d *DYDXClient) Name() string         { return "dydx" }
func (d *DYDXClient) FeesBps() float64     { return d.feeBps }
func (d *DYDXClient) MinBaseQty(_ string) float64 { return 0 }

// GetInstrumentMeta fetches instrument constraints for the given dYdX market.
// Endpoint: GET https://indexer.dydx.trade/v4/perpetualMarkets?ticker=BTC-USD
// Response (live, BTC-USD):
//   { "markets": { "BTC-USD": { "ticker":"BTC-USD",
//       "tickSize":"1", "stepSize":"0.0001", "atomicResolution":-10, ... } } }
//
// dYdX indexer does not surface explicit minQty / minNotional / maxQty for
// perpetual markets — stepSize is effectively the smallest order, so we set
// MinQty = LotStep = stepSize and leave MinNotionalUSD = MaxQty = 0.
func (d *DYDXClient) GetInstrumentMeta(ctx context.Context, symbol string) (InstrumentMeta, error) {
	body, err := d.indexerGet(ctx, "/perpetualMarkets?ticker="+symbol)
	if err != nil {
		return InstrumentMeta{}, err
	}
	var resp struct {
		Markets map[string]struct {
			Ticker   string `json:"ticker"`
			TickSize string `json:"tickSize"`
			StepSize string `json:"stepSize"`
		} `json:"markets"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return InstrumentMeta{}, fmt.Errorf("dydx perpetualMarkets parse: %w", err)
	}
	mkt, ok := resp.Markets[symbol]
	if !ok {
		return InstrumentMeta{}, fmt.Errorf("dydx: market %s not found", symbol)
	}
	tick, _ := strconv.ParseFloat(mkt.TickSize, 64)
	step, _ := strconv.ParseFloat(mkt.StepSize, 64)
	return InstrumentMeta{
		Symbol:         symbol,
		MinNotionalUSD: 0,
		MinQty:         step,
		LotStep:        step,
		TickSize:       tick,
		MaxQty:         0,
	}, nil
}

func (d *DYDXClient) SymbolFor(normPair string) string {
	if s, ok := d.symbols[normPair]; ok {
		return s
	}
	// Fallback: "SOL/$" → "SOL-USD"
	base := strings.TrimSuffix(normPair, "/$")
	return base + "-USD"
}

// --- Indexer REST helpers ---

func (d *DYDXClient) indexerGet(ctx context.Context, path string) (json.RawMessage, error) {
	url := dydxIndexerREST + path

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("dydx request: %w", err)
	}

	resp, err := d.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("dydx http: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("dydx read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("dydx GET %s: status %d: %s", path, resp.StatusCode, string(body))
	}

	return json.RawMessage(body), nil
}

// --- Exchange interface ---

// PlaceOrder sends an order via the local order-relay service.
// The relay handles Cosmos transaction signing and broadcasting.
// Request format: POST {orderRelayURL}/order with JSON body.
func (d *DYDXClient) PlaceOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	if d.orderRelayURL == "" {
		return nil, fmt.Errorf("dydx: order relay URL not configured — cannot place orders without Cosmos signer")
	}

	relayReq := map[string]interface{}{
		"market":       req.Symbol,
		"side":         string(req.Side),
		"type":         string(req.Type),
		"size":         req.Size,
		"price":        req.Price,
		"time_in_force": string(req.TimeInForce),
		"reduce_only":  req.ReduceOnly,
		"client_id":    req.ClientID,
		"address":      d.address,
		"subaccount":   d.subaccount,
	}

	bodyBytes, _ := json.Marshal(relayReq)
	httpReq, err := http.NewRequestWithContext(ctx, "POST", d.orderRelayURL+"/order", strings.NewReader(string(bodyBytes)))
	if err != nil {
		return nil, fmt.Errorf("dydx relay request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := d.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("dydx relay http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("dydx relay read: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("dydx relay: status %d: %s", resp.StatusCode, string(respBody))
	}

	var result OrderResult
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("dydx relay parse: %w", err)
	}
	result.Symbol = req.Symbol
	result.Side = req.Side
	result.Timestamp = time.Now()
	result.RawJSON = string(respBody)

	// Validate: if relay returned empty/zero response, treat as error
	if result.OrderID == "" && result.FilledSize == 0 && result.FilledPrice == 0 {
		return nil, fmt.Errorf("dydx relay: empty response — relay may not be running (body: %s)", string(respBody))
	}

	// dYdX short-term orders: relay returns "submitted" but fill happens async.
	// Poll the indexer fills endpoint for up to 3 seconds to get fill info.
	if result.FilledSize == 0 && result.Status == "submitted" {
		d.log.Info("dydx order submitted, polling for fill",
			zap.String("order_id", result.OrderID),
			zap.String("market", req.Symbol),
		)
		for i := 0; i < 6; i++ {
			time.Sleep(500 * time.Millisecond)
			fillSize, fillPrice, err := d.pollFill(ctx, req.Symbol)
			if err != nil {
				d.log.Warn("dydx fill poll error", zap.Error(err))
				continue
			}
			if fillSize > 0 {
				result.FilledSize = fillSize
				result.FilledPrice = fillPrice
				result.Status = "filled"
				d.log.Info("dydx fill detected",
					zap.Float64("filled_size", fillSize),
					zap.Float64("filled_price", fillPrice),
				)
				break
			}
		}
		if result.FilledSize == 0 {
			d.log.Warn("dydx order submitted but no fill detected after polling",
				zap.String("order_id", result.OrderID),
			)
		}
	}

	// Store market for later cancellation
	d.orderMarkets.Store(result.OrderID, req.Symbol)

	return &result, nil
}

func (d *DYDXClient) CancelOrder(ctx context.Context, orderID string) error {
	if d.orderRelayURL == "" {
		return fmt.Errorf("dydx: order relay URL not configured")
	}

	// Look up the market from the stored mapping
	market := ""
	if m, ok := d.orderMarkets.Load(orderID); ok {
		market = m.(string)
		d.orderMarkets.Delete(orderID)
	}

	body := fmt.Sprintf(`{"order_id":"%s","address":"%s","subaccount":%d,"market":"%s"}`, orderID, d.address, d.subaccount, market)
	httpReq, err := http.NewRequestWithContext(ctx, "DELETE", d.orderRelayURL+"/order", strings.NewReader(body))
	if err != nil {
		return fmt.Errorf("dydx relay cancel: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := d.httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("dydx relay http: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("dydx relay cancel: status %d: %s", resp.StatusCode, string(respBody))
	}
	return nil
}

func (d *DYDXClient) GetPositions(ctx context.Context) ([]Position, error) {
	path := fmt.Sprintf("/perpetualPositions?address=%s&subaccountNumber=%d", d.address, d.subaccount)
	raw, err := d.indexerGet(ctx, path)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Positions []struct {
			Market      string `json:"market"`
			Side        string `json:"side"` // "LONG" or "SHORT"
			Size        string `json:"size"`
			EntryPrice  string `json:"entryPrice"`
			UnrealPnL   string `json:"unrealizedPnl"`
		} `json:"positions"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("dydx parse positions: %w", err)
	}

	positions := make([]Position, 0, len(resp.Positions))
	for _, p := range resp.Positions {
		side := SideBuy
		if p.Side == "SHORT" {
			side = SideSell
		}
		size := parseFloat(p.Size)
		if size == 0 {
			continue
		}
		if size < 0 {
			size = -size
		}
		positions = append(positions, Position{
			Symbol:        p.Market,
			Side:          side,
			Size:          size,
			EntryPrice:    parseFloat(p.EntryPrice),
			UnrealizedPnL: parseFloat(p.UnrealPnL),
			Timestamp:     time.Now(),
		})
	}
	return positions, nil
}

func (d *DYDXClient) GetBalance(ctx context.Context, currency string) (*Balance, error) {
	path := fmt.Sprintf("/addresses/%s/subaccountNumber/%d", d.address, d.subaccount)
	raw, err := d.indexerGet(ctx, path)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Subaccount struct {
			Equity     string `json:"equity"`
			FreeCollat string `json:"freeCollateral"`
		} `json:"subaccount"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("dydx parse balance: %w", err)
	}

	return &Balance{
		Currency:  "USDC",
		Total:     parseFloat(resp.Subaccount.Equity),
		Available: parseFloat(resp.Subaccount.FreeCollat),
		Timestamp: time.Now(),
	}, nil
}

func (d *DYDXClient) CloseAllPositions(ctx context.Context) (int, error) {
	positions, err := d.GetPositions(ctx)
	if err != nil {
		return 0, fmt.Errorf("dydx get positions: %w", err)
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
		_, err := d.PlaceOrder(ctx, req)
		if err != nil {
			d.log.Error("close position failed", zap.String("symbol", pos.Symbol), zap.Error(err))
			continue
		}
		closed++
	}
	return closed, nil
}

// pollFill checks the indexer fills endpoint for recent fills on the given market.
// Returns (filledSize, avgPrice, error).
func (d *DYDXClient) pollFill(ctx context.Context, market string) (float64, float64, error) {
	path := fmt.Sprintf("/fills?address=%s&subaccountNumber=%d&market=%s&marketType=PERPETUAL&limit=1", d.address, d.subaccount, market)
	raw, err := d.indexerGet(ctx, path)
	if err != nil {
		return 0, 0, err
	}

	var resp struct {
		Fills []struct {
			Size      string `json:"size"`
			Price     string `json:"price"`
			CreatedAt string `json:"createdAt"`
		} `json:"fills"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return 0, 0, fmt.Errorf("dydx parse fills: %w", err)
	}

	if len(resp.Fills) == 0 {
		return 0, 0, nil
	}

	// Check if the most recent fill is fresh (within last 10 seconds)
	fill := resp.Fills[0]
	createdAt, err := time.Parse(time.RFC3339Nano, fill.CreatedAt)
	if err == nil && time.Since(createdAt) > 10*time.Second {
		return 0, 0, nil // stale fill, not ours
	}

	size := parseFloat(fill.Size)
	price := parseFloat(fill.Price)
	return size, price, nil
}

// --- PriceFeed interface (Indexer WS) ---

func (d *DYDXClient) Subscribe(ctx context.Context, symbols []string) (<-chan TopOfBook, error) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, dydxIndexerWS, nil)
	if err != nil {
		return nil, fmt.Errorf("dydx ws dial: %w", err)
	}

	ch := make(chan TopOfBook, 256)

	// Subscribe to orderbook for each market
	for _, sym := range symbols {
		subMsg := map[string]interface{}{
			"type":    "subscribe",
			"channel": "v4_orderbook",
			"id":      sym,
		}
		if err := conn.WriteJSON(subMsg); err != nil {
			conn.Close()
			return nil, fmt.Errorf("dydx ws subscribe %s: %w", sym, err)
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
					d.log.Error("dydx ws read", zap.Error(err))
				}
				return
			}

			var frame struct {
				Type    string          `json:"type"`
				Channel string          `json:"channel"`
				ID      string          `json:"id"` // market ticker
				Contents json.RawMessage `json:"contents"`
			}
			if err := json.Unmarshal(msg, &frame); err != nil {
				continue
			}
			if frame.Channel != "v4_orderbook" {
				continue
			}

			// Parse orderbook snapshot or update — extract best bid/ask
			var book struct {
				Bids []struct {
					Price string `json:"price"`
					Size  string `json:"size"`
				} `json:"bids"`
				Asks []struct {
					Price string `json:"price"`
					Size  string `json:"size"`
				} `json:"asks"`
			}
			if err := json.Unmarshal(frame.Contents, &book); err != nil {
				continue
			}

			tob := TopOfBook{
				Exchange:  "dydx",
				Symbol:    frame.ID,
				Timestamp: time.Now(),
			}
			if len(book.Bids) > 0 {
				tob.BidPrice = parseFloat(book.Bids[0].Price)
				tob.BidSize = parseFloat(book.Bids[0].Size)
			}
			if len(book.Asks) > 0 {
				tob.AskPrice = parseFloat(book.Asks[0].Price)
				tob.AskSize = parseFloat(book.Asks[0].Size)
			}

			// Only emit if we have both sides
			if tob.BidPrice > 0 && tob.AskPrice > 0 {
				if tob.BidPrice <= 0 || tob.AskPrice <= 0 || tob.BidPrice >= tob.AskPrice {
					continue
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

// --- Helpers ---

func parseFloat(s string) float64 {
	var f float64
	fmt.Sscanf(s, "%f", &f)
	return f
}

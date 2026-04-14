package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// =============================================================================
// Deribit Exchange Parser — STATEFUL (Delta-based updates)
//
// WS Endpoint: wss://www.deribit.com/ws/api/v2
//
// Market Type:
//   PERP:  Perpetual markets (derivatives)
//          Symbol format: "BTC-PERPETUAL", "ETH-PERPETUAL", "SOL-PERPETUAL"
//          Canonical pair: "BTC/USD" → exchange symbol: "BTC-PERPETUAL"
//          Subscribe: {"jsonrpc":"2.0","id":1,"method":"public/subscribe",
//                      "params":{"channels":["book.BTC-PERPETUAL.100ms"]}}
//
// Channel Format: "book.{INSTRUMENT}.none.20.100ms"
//   - INSTRUMENT: "BTC-PERPETUAL", "ETH-PERPETUAL", etc.
//   - Depth: 20 levels per side
//   - Update interval: 100ms
//
// Message Format — JSON-RPC 2.0 Notification:
//   {
//     "jsonrpc": "2.0",
//     "method": "subscription",
//     "params": {
//       "channel": "book.BTC-PERPETUAL.100ms",
//       "data": {
//         "type": "snapshot",
//         "timestamp": 1704067200123,
//         "instrument_name": "BTC-PERPETUAL",
//         "change_id": 12345678,
//         "bids": [["new", "42100.50", "1.234"], ...],
//         "asks": [["new", "42101.00", "0.890"], ...]
//       }
//     }
//   }
//
// Delta Updates (type: "change"):
//   - bids/asks entries: ["new"|"change"|"delete", price_string, amount_string]
//   - "new": insert or upsert at price
//   - "change": update qty at price
//   - "delete": remove price level
//   - Has "prev_change_id" for sequence validation
//
// IMPORTANT: Deribit uses DELTA-based updates. The parser is STATEFUL:
//   1. First message is type: "snapshot" — replace entire book
//   2. Subsequent messages are type: "change" — apply deltas to local state
//
// Ping: Send {"jsonrpc":"2.0","id":9999,"method":"public/ping"}
//
// Timestamp: Unix milliseconds (field: "timestamp")
// Quote asset: USD (standard for Deribit perpetuals)
// Source: https://docs.deribit.com/
// =============================================================================

// DeribitWsMessage wraps incoming WebSocket messages (JSON-RPC 2.0)
type DeribitWsMessage struct {
	Jsonrpc string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  DeribitParams   `json:"params,omitempty"`
	ID      int             `json:"id,omitempty"`
}

// DeribitParams contains subscription data
type DeribitParams struct {
	Channel string         `json:"channel"`
	Data    DeribitBookData `json:"data,omitempty"`
}

// DeribitBookData represents the orderbook data from Deribit
// IMPORTANT: Deribit sends bids/asks as mixed-type arrays:
//   ["new", 74484.0, 224770.0]  — [string, float, float]
// We use []interface{} because Go's json package cannot unmarshal
// JSON numbers into string fields.
type DeribitBookData struct {
	Type           string            `json:"type"` // "snapshot" or "change"
	Timestamp      int64             `json:"timestamp"`
	InstrumentName string            `json:"instrument_name"`
	ChangeID       int64             `json:"change_id"`
	PrevChangeID   int64             `json:"prev_change_id,omitempty"` // for "change" type
	Bids           [][]interface{}   `json:"bids"`                      // [action(string), price(float64), amount(float64)]
	Asks           [][]interface{}   `json:"asks"`                      // [action(string), price(float64), amount(float64)]
}

// deribitBook represents a single orderbook state (local cache)
type deribitBook struct {
	bids     map[string]float64 // price -> quantity
	asks     map[string]float64 // price -> quantity
	changeID int64
}

// DeribitPerpParser implements ExchangeParser for Deribit perpetuals.
// STATEFUL: Maintains local orderbook state and applies delta updates.
type DeribitPerpParser struct {
	books map[string]*deribitBook // instrument name -> book state
	mu    sync.RWMutex
}

// NewDeribitPerpParser creates a new Deribit perpetuals parser.
func NewDeribitPerpParser() *DeribitPerpParser {
	return &DeribitPerpParser{
		books: make(map[string]*deribitBook),
	}
}

// ============================================================================
// DeribitPerpParser implementation
// ============================================================================

// BuildSubscribeMsg creates two newline-delimited JSON-RPC messages:
// 1. public/set_heartbeat to enable heartbeat responses (critical for keeping connection alive)
// 2. public/subscribe for orderbook channels
// Deribit requires set_heartbeat to be called; without it, data may not flow continuously.
func (p *DeribitPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	// Build heartbeat setup message
	heartbeatMsg := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      0,
		"method":  "public/set_heartbeat",
		"params": map[string]interface{}{
			"interval": 30,
		},
	}

	heartbeatBytes, err := json.Marshal(heartbeatMsg)
	if err != nil {
		return nil, fmt.Errorf("deribit heartbeat marshal: %w", err)
	}

	// Build subscription message
	channels := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USD" -> "BTC-PERPETUAL"
		channel := fmt.Sprintf("book.%s.100ms", symbol)
		channels = append(channels, channel)
	}

	subscribeMsg := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "public/subscribe",
		"params": map[string]interface{}{
			"channels": channels,
		},
	}

	subscribeBytes, err := json.Marshal(subscribeMsg)
	if err != nil {
		return nil, fmt.Errorf("deribit subscribe marshal: %w", err)
	}

	// Combine both messages with newline delimiter
	// The WebSocket handler will send them as separate frames
	combined := append(heartbeatBytes, '\n')
	combined = append(combined, subscribeBytes...)

	return combined, nil
}

// ParseMessage parses a Deribit WebSocket message into RawOrderbook.
// Handles both snapshot (first message) and delta (subsequent) updates.
// Returns nil if message is not a subscription update (e.g., subscription acks,
// heartbeats, or other JSON-RPC messages). The periodic ping from BuildPingMsg
// serves as a keep-alive response to Deribit's test_request heartbeats.
func (p *DeribitPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg DeribitWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("deribit unmarshal: %w", err)
	}

	// Only process subscription updates (method: "subscription")
	// All other messages (subscription acks, heartbeats, pings, etc.) return nil
	if msg.Method != "subscription" {
		return nil, nil
	}

	// Extract data from params
	if msg.Params.Data.InstrumentName == "" {
		return nil, nil
	}

	bookData := msg.Params.Data

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state for this instrument
	instrument := bookData.InstrumentName
	book, exists := p.books[instrument]
	if !exists {
		book = &deribitBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
		}
		p.books[instrument] = book
	}

	// Handle snapshot (full replacement)
	if bookData.Type == "snapshot" {
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)

		for _, entry := range bookData.Bids {
			_, priceStr, qty, ok := parseDeribitEntry(entry)
			if !ok || qty <= 0 {
				continue
			}
			book.bids[priceStr] = qty
		}

		for _, entry := range bookData.Asks {
			_, priceStr, qty, ok := parseDeribitEntry(entry)
			if !ok || qty <= 0 {
				continue
			}
			book.asks[priceStr] = qty
		}

		book.changeID = bookData.ChangeID
	} else if bookData.Type == "change" {
		// Handle delta updates (apply changes to existing book)
		for _, entry := range bookData.Bids {
			action, priceStr, qty, ok := parseDeribitEntry(entry)
			if !ok {
				continue
			}

			switch action {
			case "new", "change":
				if qty > 0 {
					book.bids[priceStr] = qty
				}
			case "delete":
				delete(book.bids, priceStr)
			}
		}

		for _, entry := range bookData.Asks {
			action, priceStr, qty, ok := parseDeribitEntry(entry)
			if !ok {
				continue
			}

			switch action {
			case "new", "change":
				if qty > 0 {
					book.asks[priceStr] = qty
				}
			case "delete":
				delete(book.asks, priceStr)
			}
		}

		book.changeID = bookData.ChangeID
	}

	// Convert local book state to sorted RawOrderbook
	return p.buildRawOrderbook(book, pair, bookData.Timestamp), nil
}

// parseDeribitEntry extracts action, price (as string key), and quantity from
// a Deribit bid/ask entry. Deribit sends mixed-type arrays:
//   ["new", 74484.0, 224770.0]  — action(string), price(float64), qty(float64)
// Returns (action, priceStr, qty, ok).
func parseDeribitEntry(entry []interface{}) (string, string, float64, bool) {
	if len(entry) < 3 {
		return "", "", 0, false
	}

	action, ok := entry[0].(string)
	if !ok {
		return "", "", 0, false
	}

	// Price can be float64 (most common) or string
	var priceStr string
	switch v := entry[1].(type) {
	case float64:
		priceStr = strconv.FormatFloat(v, 'f', -1, 64)
	case string:
		priceStr = v
	default:
		return "", "", 0, false
	}

	// Quantity can be float64 (most common) or string
	var qty float64
	switch v := entry[2].(type) {
	case float64:
		qty = v
	case string:
		var err error
		qty, err = strconv.ParseFloat(v, 64)
		if err != nil {
			return "", "", 0, false
		}
	default:
		return "", "", 0, false
	}

	return action, priceStr, qty, true
}

// buildRawOrderbook converts the internal deribitBook state to a RawOrderbook.
// Sorts bids (descending) and asks (ascending).
//
// IMPORTANT: Deribit has two perpetual types with different amount semantics:
//   - Inverse (BTC-PERPETUAL, ETH-PERPETUAL): amount is in USD.
//     We convert: coinQty = usdAmount / price.
//   - Linear (SOL_USDC-PERPETUAL, etc.): amount is already in base coins.
//     No conversion needed — qty is used directly.
//
// Detection: the pair's symbol from GetPairSymbol tells us the type.
// If the instrument contains "_USDC", it's linear.
func (p *DeribitPerpParser) buildRawOrderbook(book *deribitBook, pair string, tsMs int64) *RawOrderbook {
	// Detect if this is a linear (USDC-settled) or inverse perpetual
	symbol := p.GetPairSymbol(pair)
	isLinear := strings.Contains(symbol, "_USDC")

	// Build bids slice and sort by price descending
	bids := make([]OrderLevel, 0, len(book.bids))
	for priceStr, rawQty := range book.bids {
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil || price <= 0 {
			continue
		}
		if rawQty > 0 {
			qty := rawQty
			if !isLinear {
				// Inverse: convert USD amount to coin quantity
				qty = rawQty / price
			}
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}
	sort.Slice(bids, func(i, j int) bool {
		return bids[i].Price > bids[j].Price // descending
	})

	// Build asks slice and sort by price ascending
	asks := make([]OrderLevel, 0, len(book.asks))
	for priceStr, rawQty := range book.asks {
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil || price <= 0 {
			continue
		}
		if rawQty > 0 {
			qty := rawQty
			if !isLinear {
				// Inverse: convert USD amount to coin quantity
				qty = rawQty / price
			}
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}
	sort.Slice(asks, func(i, j int) bool {
		return asks[i].Price < asks[j].Price // ascending
	})

	// Extract quote asset from pair (e.g., "BTC/USD" -> "USD")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	} else {
		quoteAsset = "USD"
	}

	// Convert unix milliseconds to time.Time
	tsExchange := time.UnixMilli(tsMs)

	return &RawOrderbook{
		Exchange:       "deribit",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 100, // Deribit sends updates every 100ms per channel spec
	}
}

// GetWSURL returns the WebSocket URL for Deribit
func (p *DeribitPerpParser) GetWSURL() string {
	return "wss://www.deribit.com/ws/api/v2"
}

// GetMarketType returns the market type for Deribit perpetuals
func (p *DeribitPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to Deribit perpetual symbol.
// Deribit has two perpetual types:
//   - Inverse (BTC, ETH only): "BTC-PERPETUAL", "ETH-PERPETUAL"
//   - Linear (all others, USDC-settled): "SOL_USDC-PERPETUAL", "XRP_USDC-PERPETUAL"
// Both use the same WS channel format: book.{INSTRUMENT}.100ms
func (p *DeribitPerpParser) GetPairSymbol(pair string) string {
	parts := strings.Split(pair, "/")
	if len(parts) < 1 {
		return pair + "-PERPETUAL"
	}
	base := parts[0]
	// BTC and ETH have inverse perpetuals (settled in the base currency)
	if base == "BTC" || base == "ETH" {
		return base + "-PERPETUAL"
	}
	// Everything else is a linear USDC-settled perpetual
	return base + "_USDC-PERPETUAL"
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *DeribitPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Deribit symbol → canonical pair map for perpetuals.
// Inverse: "BTC-PERPETUAL" → "BTC/USD", Linear: "SOL_USDC-PERPETUAL" → "SOL/USD"
func (p *DeribitPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg builds a JSON-RPC ping message for Deribit.
// Implements AppPinger interface.
func (p *DeribitPerpParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      9999,
		"method":  "public/ping",
	}
	b, _ := json.Marshal(msg)
	return b
}

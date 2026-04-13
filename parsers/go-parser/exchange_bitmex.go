package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// =============================================================================
// BitMEX Perpetuals Exchange Parser
//
// WS Endpoint: wss://ws.bitmex.com/realtime
// Symbol format: XBTUSD, ETHUSD, XBTUDT (BTC/USD, ETH/USD, BTC/USDT perps)
// Canonical pair format: BTC/USD, ETH/USD, BTC/USDT
//
// Subscribe message (single message with all symbols):
//   {"op":"subscribe","args":["orderBookL2_25:XBTUSD","orderBookL2_25:ETHUSD"]}
//
// Response types:
//   1. Info/welcome:
//      {"info":"Welcome to BitMEX Realtime API.","version":"..."}
//      → Skip (return nil)
//
//   2. Subscription confirmation:
//      {"subscribe":"orderBookL2_25:XBTUSD","success":true}
//      → Skip (return nil)
//
//   3. Order book messages:
//      {"table":"orderBookL2_25","action":"partial","data":[...]}
//      {"table":"orderBookL2_25","action":"insert","data":[...]}
//      {"table":"orderBookL2_25","action":"update","data":[...]}
//      {"table":"orderBookL2_25","action":"delete","data":[...]}
//
// Actions:
//   - "partial" — full snapshot, rebuild entire book
//   - "insert" — new level(s), add to book
//   - "update" — changed level(s), update by id
//   - "delete" — removed level(s), remove by id
//
// Data format:
//   [
//     {"symbol":"XBTUSD","id":8799000200,"side":"Buy","price":45100.5,"size":500},
//     {"symbol":"XBTUSD","id":8799000100,"side":"Sell","price":45200.0,"size":300}
//   ]
//
// Timestamp: May include "timestamp" field in data messages (ISO 8601 format).
// Market type: PERP (perpetuals only, no spot).
// Symbol mapping: BTC/USD → XBTUSD, ETH/USD → ETHUSD
//   (Replace BTC→XBT at start, remove /)
//
// Rate limit: ~50ms throttled updates per symbol per connection.
// State management: Parser maintains local order book per symbol.
//
// Source: https://www.bitmex.com/app/wsAPI
// =============================================================================

// BitMEXDataEntry represents a single level in the order book update
type BitMEXDataEntry struct {
	Symbol    string  `json:"symbol"`
	ID        int64   `json:"id"`
	Side      string  `json:"side"` // "Buy" | "Sell"
	Price     float64 `json:"price"`
	Size      float64 `json:"size"`
	Timestamp string  `json:"timestamp"` // ISO 8601 format
}

// BitMEXMessage represents a BitMEX WebSocket message
type BitMEXMessage struct {
	Info      string             `json:"info"`      // welcome/info message
	Subscribe string             `json:"subscribe"` // subscription confirmation
	Success   bool               `json:"success"`   // subscription success flag
	Table     string             `json:"table"`     // "orderBookL2_25"
	Action    string             `json:"action"`    // "partial", "insert", "update", "delete"
	Data      []BitMEXDataEntry  `json:"data"`      // order book updates
	Timestamp string             `json:"timestamp"` // timestamp (ISO 8601)
}

// bitmexLevel represents a single price level in the local order book
type bitmexLevel struct {
	side  string  // "Buy" | "Sell"
	price float64
	size  float64
}

// bitmexBook represents the local state of an order book for a single symbol
type bitmexBook struct {
	levels map[int64]*bitmexLevel // id → level
}

// BitMEXParser implements ExchangeParser interface for BitMEX perpetuals
type BitMEXParser struct {
	mu    sync.Mutex
	books map[string]*bitmexBook // symbol (e.g., "XBTUSD") → order book state
}

// NewBitMEXParser creates a new BitMEX parser instance
func NewBitMEXParser() *BitMEXParser {
	return &BitMEXParser{
		books: make(map[string]*bitmexBook),
	}
}

// BuildSubscribeMsg creates a single WebSocket subscription message for all symbols
// Format: {"op":"subscribe","args":["orderBookL2_25:XBTUSD","orderBookL2_25:ETHUSD"]}
func (p *BitMEXParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	args := make([]string, len(pairs))
	for i, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		args[i] = fmt.Sprintf("orderBookL2_25:%s", symbol)
	}

	msg := map[string]interface{}{
		"op":   "subscribe",
		"args": args,
	}

	return json.Marshal(msg)
}

// ParseMessage parses a BitMEX WebSocket message into RawOrderbook
func (p *BitMEXParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg BitMEXMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("bitmex unmarshal: %w", err)
	}

	// Skip info/welcome messages
	if msg.Info != "" {
		return nil, nil
	}

	// Skip subscription confirmation messages
	if msg.Subscribe != "" {
		return nil, nil
	}

	// Skip non-orderbook messages
	if msg.Table != "orderBookL2_25" || msg.Action == "" {
		return nil, nil
	}

	symbol := p.GetPairSymbol(pair)

	// Ensure we have a book for this symbol
	p.mu.Lock()
	if _, exists := p.books[symbol]; !exists {
		p.books[symbol] = &bitmexBook{
			levels: make(map[int64]*bitmexLevel),
		}
	}
	book := p.books[symbol]
	p.mu.Unlock()

	// Process the action
	p.mu.Lock()
	defer p.mu.Unlock()

	switch msg.Action {
	case "partial":
		// Full snapshot — clear and rebuild the book
		book.levels = make(map[int64]*bitmexLevel)
		for _, entry := range msg.Data {
			if entry.Symbol == symbol {
				book.levels[entry.ID] = &bitmexLevel{
					side:  entry.Side,
					price: entry.Price,
					size:  entry.Size,
				}
			}
		}

	case "insert":
		// Add new levels
		for _, entry := range msg.Data {
			if entry.Symbol == symbol {
				book.levels[entry.ID] = &bitmexLevel{
					side:  entry.Side,
					price: entry.Price,
					size:  entry.Size,
				}
			}
		}

	case "update":
		// Update existing levels (size can change)
		for _, entry := range msg.Data {
			if entry.Symbol == symbol {
				if level, exists := book.levels[entry.ID]; exists {
					level.size = entry.Size
				}
			}
		}

	case "delete":
		// Remove levels by id
		for _, entry := range msg.Data {
			if entry.Symbol == symbol {
				delete(book.levels, entry.ID)
			}
		}
	}

	// Extract timestamp from data entries (BitMEX puts timestamp per-entry, not top-level)
	var timestamp string
	for _, entry := range msg.Data {
		if entry.Symbol == symbol && entry.Timestamp != "" {
			timestamp = entry.Timestamp
			break
		}
	}

	// Build the RawOrderbook from the current state
	ob := p.buildOrderbookFromState(symbol, pair, timestamp)
	return ob, nil
}

// buildOrderbookFromState constructs a RawOrderbook from the current book state
// MUST be called while holding p.mu lock
func (p *BitMEXParser) buildOrderbookFromState(symbol, pair, timestamp string) *RawOrderbook {
	book := p.books[symbol]

	// Separate bids and asks
	var bids []OrderLevel
	var asks []OrderLevel

	for _, level := range book.levels {
		if level.size == 0 {
			continue // skip zero-size levels
		}

		ol := OrderLevel{Price: level.price, Qty: level.size}
		if level.side == "Buy" {
			bids = append(bids, ol)
		} else if level.side == "Sell" {
			asks = append(asks, ol)
		}
	}

	// Sort bids descending by price (best bid first)
	sort.Slice(bids, func(i, j int) bool {
		return bids[i].Price > bids[j].Price
	})

	// Sort asks ascending by price (best ask first)
	sort.Slice(asks, func(i, j int) bool {
		return asks[i].Price < asks[j].Price
	})

	// Extract quote asset from pair (e.g., "BTC/USD" -> "USD")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	// Parse timestamp if present
	var tsExchange time.Time
	if timestamp != "" {
		if t, err := time.Parse(time.RFC3339Nano, timestamp); err == nil {
			tsExchange = t
		} else if t, err := time.Parse(time.RFC3339, timestamp); err == nil {
			tsExchange = t
		}
	}

	ob := &RawOrderbook{
		Exchange:       "bitmex",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0, // BitMEX sends on change; ~50ms throttle
	}

	return ob
}

// GetWSURL returns the WebSocket URL for BitMEX
func (p *BitMEXParser) GetWSURL() string {
	return "wss://ws.bitmex.com/realtime"
}

// GetMarketType returns the market type for BitMEX (perpetuals only)
func (p *BitMEXParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts normalized pair to BitMEX format
// Examples:
//   "BTC/USD" → "XBTUSD"
//   "ETH/USD" → "ETHUSD"
//   "SOL/USD" → "SOLUSD"
//   "BTC/USDT" → "XBTUDT" (if applicable)
func (p *BitMEXParser) GetPairSymbol(pair string) string {
	// Remove "/" separator
	symbol := strings.ReplaceAll(pair, "/", "")

	// Replace "BTC" at the start with "XBT"
	if strings.HasPrefix(symbol, "BTC") {
		symbol = "XBT" + symbol[3:]
	}

	return symbol
}

// BuildStreamURL returns baseURL unchanged
// BitMEX uses SUBSCRIBE messages (not URL parameters) to specify subscriptions
func (p *BitMEXParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates a map from BitMEX format to canonical pair format
// Examples: "XBTUSD" → "BTC/USD", "ETHUSD" → "ETH/USD"
func (p *BitMEXParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg returns a ping message for BitMEX
// BitMEX accepts plain "ping" as a text message
func (p *BitMEXParser) BuildPingMsg() []byte {
	return []byte("ping")
}

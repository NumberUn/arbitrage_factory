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
// Toobit Exchange Parser — STATEFUL (Snapshot + Delta)
//
// WS Endpoint: wss://stream.toobit.com/quote/ws/v1
// Both Spot and Perpetual use the same endpoint
//
// Subscription format (JSON per pair):
// {"symbol":"BTCUSDT","topic":"depth","event":"sub","params":{"binary":false}}
//
// Depth message format:
// {
//   "symbol":"BTCUSDT",
//   "symbolName":"BTCUSDT",
//   "topic":"depth",
//   "params":{"realtimeInterval":"24h","binary":false},
//   "data":[{
//     "s":"BTCUSDT",
//     "t":1654600034123,
//     "v":"1234",
//     "b":[["43400.00","1.500"], ...],      // bids: [price, qty]
//     "a":[["43500.00","0.800"], ...]       // asks: [price, qty]
//   }],
//   "f":true,                               // f=true: snapshot, f=false: delta
//   "sendTime":1654600034125
// }
//
// Ping/Pong: Send {"ping":timestamp_ms}, receive {"pong":timestamp_ms}
//
// STATEFUL: Snapshot (f=true) replaces entire book, delta (f=false) applies changes.
// =============================================================================

// ToobitDepthData represents a single depth update from Toobit
type ToobitDepthData struct {
	Symbol string      `json:"s"` // e.g., "BTCUSDT"
	Ts     int64       `json:"t"` // timestamp milliseconds
	V      string      `json:"v"` // version/sequence ID for delta ordering
	Bids   [][]string  `json:"b"` // [["price", "qty"], ...]
	Asks   [][]string  `json:"a"` // [["price", "qty"], ...]
}

// ToobitWsMessage represents a Toobit WebSocket message
type ToobitWsMessage struct {
	Symbol     string          `json:"symbol"`     // e.g., "BTCUSDT"
	SymbolName string          `json:"symbolName"` // e.g., "BTCUSDT"
	Topic      string          `json:"topic"`      // "depth"
	Params     json.RawMessage `json:"params"`     // subscription params
	Data       []ToobitDepthData `json:"data"`       // depth updates
	IsSnapshot bool            `json:"f"`          // true=snapshot, false=delta
	SendTime   int64           `json:"sendTime"`   // exchange send timestamp ms
}

// toobitBook represents orderbook state for a symbol
type toobitBook struct {
	bids          map[string]float64 // price_string -> quantity
	asks          map[string]float64 // price_string -> quantity
	version       int64              // version from "v" field in depth updates
	needsSnapshot bool               // true when book is cleared due to corruption, waiting for f=true
}

// isCrossed checks if the orderbook is crossed (best_bid >= best_ask).
// This indicates corrupted state; should not occur in normal orderbook updates.
func (book *toobitBook) isCrossed() bool {
	if len(book.bids) == 0 || len(book.asks) == 0 {
		return false
	}

	var bestBid float64
	for priceStr := range book.bids {
		if price, err := strconv.ParseFloat(priceStr, 64); err == nil {
			if price > bestBid {
				bestBid = price
			}
		}
	}

	var bestAsk float64
	hasAsk := false
	for priceStr := range book.asks {
		if price, err := strconv.ParseFloat(priceStr, 64); err == nil {
			if !hasAsk || price < bestAsk {
				bestAsk = price
				hasAsk = true
			}
		}
	}

	if !hasAsk {
		return false
	}
	return bestBid >= bestAsk
}

// ToobitSpotParser implements ExchangeParser for Toobit spot markets.
// STATEFUL: Maintains local orderbook and applies snapshot/delta updates.
type ToobitSpotParser struct {
	books map[string]*toobitBook // symbol -> book state
	mu    sync.Mutex
}

// NewToobitSpotParser creates a new Toobit spot parser with state.
func NewToobitSpotParser() *ToobitSpotParser {
	return &ToobitSpotParser{
		books: make(map[string]*toobitBook),
	}
}

// ============================================================================
// ToobitSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for Toobit spot.
// Returns JSON array of subscription messages (one per pair).
func (p *ToobitSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTCUSDT"
		msg := map[string]interface{}{
			"symbol": symbol,
			"topic":  "depth",
			"event":  "sub",
			"params": map[string]interface{}{
				"binary": false, // text format, not binary
			},
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("toobit spot marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	// Return newline-delimited JSON (one message per line)
	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a Toobit WebSocket message into RawOrderbook.
// STATEFUL: Handles both snapshot (f=true) and delta (f=false) updates.
func (p *ToobitSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg ToobitWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("toobit spot unmarshal: %w", err)
	}

	// Skip non-depth messages (e.g., subscription acks)
	if msg.Topic != "depth" || len(msg.Data) == 0 {
		return nil, nil
	}

	// Get or derive symbol
	symbol := msg.Symbol
	if symbol == "" {
		symbol = p.GetPairSymbol(pair)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &toobitBook{
			bids:          make(map[string]float64),
			asks:          make(map[string]float64),
			version:       0,
			needsSnapshot: true, // wait for first snapshot
		}
		p.books[symbol] = book
	}

	// Process each depth update (typically only one per message)
	for _, depthUpdate := range msg.Data {
		if msg.IsSnapshot {
			// Full snapshot: replace entire book and update version
			book.bids = make(map[string]float64)
			book.asks = make(map[string]float64)

			for _, level := range depthUpdate.Bids {
				if len(level) < 2 {
					continue
				}
				qty, err := strconv.ParseFloat(level[1], 64)
				if err != nil {
					continue
				}
				if qty > 0 {
					book.bids[level[0]] = qty
				}
			}

			for _, level := range depthUpdate.Asks {
				if len(level) < 2 {
					continue
				}
				qty, err := strconv.ParseFloat(level[1], 64)
				if err != nil {
					continue
				}
				if qty > 0 {
					book.asks[level[0]] = qty
				}
			}

			// Parse version from snapshot
			if v, err := strconv.ParseInt(depthUpdate.V, 10, 64); err == nil {
				book.version = v
			}
			book.needsSnapshot = false

			// Validate snapshot is not crossed
			if book.isCrossed() {
				// Corrupt snapshot: clear and force re-snapshot
				book.bids = make(map[string]float64)
				book.asks = make(map[string]float64)
				book.version = 0
				book.needsSnapshot = true
			}
		} else {
			// Delta update: only apply if we have a valid snapshot and are not waiting for one
			if book.needsSnapshot {
				continue // skip delta, waiting for snapshot
			}

			// Parse version from delta
			newVersion, err := strconv.ParseInt(depthUpdate.V, 10, 64)
			if err != nil {
				continue // skip if version is unparseable
			}

			// Skip stale deltas (version must be > last known version)
			if newVersion <= book.version {
				continue
			}

			// Apply delta incremental changes
			for _, level := range depthUpdate.Bids {
				if len(level) < 2 {
					continue
				}
				qty, err := strconv.ParseFloat(level[1], 64)
				if err != nil {
					continue
				}
				if qty == 0 {
					delete(book.bids, level[0])
				} else {
					book.bids[level[0]] = qty
				}
			}

			for _, level := range depthUpdate.Asks {
				if len(level) < 2 {
					continue
				}
				qty, err := strconv.ParseFloat(level[1], 64)
				if err != nil {
					continue
				}
				if qty == 0 {
					delete(book.asks, level[0])
				} else {
					book.asks[level[0]] = qty
				}
			}

			// Update version after applying delta
			book.version = newVersion

			// Validate book is not crossed after delta
			if book.isCrossed() {
				// Corrupt state: clear and force re-snapshot
				book.bids = make(map[string]float64)
				book.asks = make(map[string]float64)
				book.version = 0
				book.needsSnapshot = true
			}
		}
	}

	// Build RawOrderbook from current state
	return p.buildRawOrderbook(book, pair, &msg.Data[0]), nil
}

// buildRawOrderbook converts internal toobitBook state to RawOrderbook.
func (p *ToobitSpotParser) buildRawOrderbook(book *toobitBook, pair string, depth *ToobitDepthData) *RawOrderbook {
	// Build bids sorted by price descending
	bids := make([]OrderLevel, 0, len(book.bids))
	for priceStr, qty := range book.bids {
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil {
			continue
		}
		if qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}
	sort.Slice(bids, func(i, j int) bool {
		return bids[i].Price > bids[j].Price // descending
	})

	// Build asks sorted by price ascending
	asks := make([]OrderLevel, 0, len(book.asks))
	for priceStr, qty := range book.asks {
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil {
			continue
		}
		if qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}
	sort.Slice(asks, func(i, j int) bool {
		return asks[i].Price < asks[j].Price // ascending
	})

	// Parse timestamp (convert from milliseconds)
	var tsExchange time.Time
	if depth.Ts > 0 {
		tsExchange = time.UnixMilli(depth.Ts)
	}

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "toobit",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for Toobit
func (p *ToobitSpotParser) GetWSURL() string {
	return "wss://stream.toobit.com/quote/ws/v1"
}

// GetMarketType returns the market type for Toobit spot
func (p *ToobitSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to Toobit symbol.
// "BTC/USDT" -> "BTCUSDT" (no separator, like Binance)
func (p *ToobitSpotParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *ToobitSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Toobit symbol -> canonical pair map for spot.
// "BTCUSDT" -> "BTC/USDT"
func (p *ToobitSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// AppPinger interface implementation for Toobit spot
// ============================================================================

// BuildPingMsg creates a ping message for Toobit keepalive.
// Returns: {"ping":timestamp_ms}
func (p *ToobitSpotParser) BuildPingMsg() []byte {
	msg := map[string]int64{
		"ping": time.Now().UnixMilli(),
	}
	b, _ := json.Marshal(msg)
	return b
}

// IsPongMsg checks if the given message is a valid pong response.
// Toobit sends: {"pong":timestamp_ms}
func (p *ToobitSpotParser) IsPongMsg(data []byte) bool {
	var msg map[string]interface{}
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}
	_, hasPong := msg["pong"]
	return hasPong
}

// ============================================================================
// ToobitPerpParser — Perpetual Futures (STATEFUL)
//
// Toobit uses the SAME WebSocket endpoint for both spot and perpetual.
// The difference is only in the symbol format and MarketType:
//   - Spot symbol: "BTCUSDT"
//   - Perp symbol: "BTCUSDT" (same as spot, differentiated by subscription context)
//   - MarketType: "PERP" instead of "SPOT"
//
// Depth message format is identical.
// ============================================================================

// ToobitPerpParser implements ExchangeParser for Toobit perpetual markets.
// STATEFUL: Maintains local orderbook and applies snapshot/delta updates.
type ToobitPerpParser struct {
	books map[string]*toobitBook // symbol -> book state
	mu    sync.Mutex
}

// NewToobitPerpParser creates a new Toobit perpetual parser with state.
func NewToobitPerpParser() *ToobitPerpParser {
	return &ToobitPerpParser{
		books: make(map[string]*toobitBook),
	}
}

// BuildSubscribeMsg creates WebSocket subscription messages for Toobit perpetuals.
// Format is identical to spot; differentiation happens at the application level.
func (p *ToobitPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		msg := map[string]interface{}{
			"symbol": symbol,
			"topic":  "depth",
			"event":  "sub",
			"params": map[string]interface{}{
				"binary": false,
			},
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("toobit perp marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a Toobit perpetual WebSocket message into RawOrderbook.
// STATEFUL: Handles both snapshot and delta updates.
func (p *ToobitPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg ToobitWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("toobit perp unmarshal: %w", err)
	}

	if msg.Topic != "depth" || len(msg.Data) == 0 {
		return nil, nil
	}

	symbol := msg.Symbol
	if symbol == "" {
		symbol = p.GetPairSymbol(pair)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	book, exists := p.books[symbol]
	if !exists {
		book = &toobitBook{
			bids:          make(map[string]float64),
			asks:          make(map[string]float64),
			version:       0,
			needsSnapshot: true, // wait for first snapshot
		}
		p.books[symbol] = book
	}

	for _, depthUpdate := range msg.Data {
		if msg.IsSnapshot {
			// Full snapshot: replace entire book and update version
			book.bids = make(map[string]float64)
			book.asks = make(map[string]float64)

			for _, level := range depthUpdate.Bids {
				if len(level) < 2 {
					continue
				}
				qty, err := strconv.ParseFloat(level[1], 64)
				if err != nil {
					continue
				}
				if qty > 0 {
					book.bids[level[0]] = qty
				}
			}

			for _, level := range depthUpdate.Asks {
				if len(level) < 2 {
					continue
				}
				qty, err := strconv.ParseFloat(level[1], 64)
				if err != nil {
					continue
				}
				if qty > 0 {
					book.asks[level[0]] = qty
				}
			}

			// Parse version from snapshot
			if v, err := strconv.ParseInt(depthUpdate.V, 10, 64); err == nil {
				book.version = v
			}
			book.needsSnapshot = false

			// Validate snapshot is not crossed
			if book.isCrossed() {
				// Corrupt snapshot: clear and force re-snapshot
				book.bids = make(map[string]float64)
				book.asks = make(map[string]float64)
				book.version = 0
				book.needsSnapshot = true
			}
		} else {
			// Delta update: only apply if we have a valid snapshot and are not waiting for one
			if book.needsSnapshot {
				continue // skip delta, waiting for snapshot
			}

			// Parse version from delta
			newVersion, err := strconv.ParseInt(depthUpdate.V, 10, 64)
			if err != nil {
				continue // skip if version is unparseable
			}

			// Skip stale deltas (version must be > last known version)
			if newVersion <= book.version {
				continue
			}

			// Apply delta incremental changes
			for _, level := range depthUpdate.Bids {
				if len(level) < 2 {
					continue
				}
				qty, err := strconv.ParseFloat(level[1], 64)
				if err != nil {
					continue
				}
				if qty == 0 {
					delete(book.bids, level[0])
				} else {
					book.bids[level[0]] = qty
				}
			}

			for _, level := range depthUpdate.Asks {
				if len(level) < 2 {
					continue
				}
				qty, err := strconv.ParseFloat(level[1], 64)
				if err != nil {
					continue
				}
				if qty == 0 {
					delete(book.asks, level[0])
				} else {
					book.asks[level[0]] = qty
				}
			}

			// Update version after applying delta
			book.version = newVersion

			// Validate book is not crossed after delta
			if book.isCrossed() {
				// Corrupt state: clear and force re-snapshot
				book.bids = make(map[string]float64)
				book.asks = make(map[string]float64)
				book.version = 0
				book.needsSnapshot = true
			}
		}
	}

	return p.buildRawOrderbook(book, pair, &msg.Data[0]), nil
}

// buildRawOrderbook converts internal toobitBook state to RawOrderbook for perpetuals.
func (p *ToobitPerpParser) buildRawOrderbook(book *toobitBook, pair string, depth *ToobitDepthData) *RawOrderbook {
	bids := make([]OrderLevel, 0, len(book.bids))
	for priceStr, qty := range book.bids {
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil {
			continue
		}
		if qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}
	sort.Slice(bids, func(i, j int) bool {
		return bids[i].Price > bids[j].Price
	})

	asks := make([]OrderLevel, 0, len(book.asks))
	for priceStr, qty := range book.asks {
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil {
			continue
		}
		if qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}
	sort.Slice(asks, func(i, j int) bool {
		return asks[i].Price < asks[j].Price
	})

	var tsExchange time.Time
	if depth.Ts > 0 {
		tsExchange = time.UnixMilli(depth.Ts)
	}

	return &RawOrderbook{
		Exchange:       "toobit",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     "USDT",
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for Toobit (same for spot and perp)
func (p *ToobitPerpParser) GetWSURL() string {
	return "wss://stream.toobit.com/quote/ws/v1"
}

// GetMarketType returns the market type for Toobit perpetuals
func (p *ToobitPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to Toobit perpetual symbol.
// "BTC/USDT" -> "BTCUSDT" (same format as spot)
func (p *ToobitPerpParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *ToobitPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Toobit symbol -> canonical pair map for perpetuals.
// "BTCUSDT" -> "BTC/USDT"
func (p *ToobitPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg creates a ping message for Toobit perpetual keepalive.
func (p *ToobitPerpParser) BuildPingMsg() []byte {
	msg := map[string]int64{
		"ping": time.Now().UnixMilli(),
	}
	b, _ := json.Marshal(msg)
	return b
}

// IsPongMsg checks if the given message is a valid pong response.
func (p *ToobitPerpParser) IsPongMsg(data []byte) bool {
	var msg map[string]interface{}
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}
	_, hasPong := msg["pong"]
	return hasPong
}

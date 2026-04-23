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
// AscendEX Exchange Parser — STATEFUL (Delta-based updates)
//
// WS Endpoints:
//   Spot: wss://ascendex.com/1/api/pro/v1/stream
//   Perpetual: wss://ascendex.com/1/api/pro/v2/stream
//
// Market Types: SPOT and PERP (perpetual futures)
//
// Symbol Format:
//   Spot: "BTC/USDT" (forward slash)
//   Perpetual: "BTC-PERP" (hyphen-suffixed)
//   Canonical: Both converted to "BTC/USDT"
//
// Subscription Format (JSON):
// {"op":"sub","ch":"depth:BTC/USDT"} for spot depth
// {"op":"sub","ch":"depth:BTC-PERP"} for perpetual depth
//
// Message Format (snapshot):
// {
//   "m": "depth",
//   "symbol": "BTC/USDT",
//   "data": {
//     "ts": 1234567890123,           // Unix milliseconds
//     "seqnum": 12345,               // Sequence number (optional)
//     "asks": [["43500", "1.5"], ...],
//     "bids": [["43400", "2.1"], ...]
//   }
// }
//
// Message Format (delta, if seqnum increments):
// Same structure as snapshot, but only contains changed levels.
// AscendEX API sends full snapshots initially, then deltas.
// Levels with qty=0 should be removed.
//
// Ping/Keepalive: Send {"op":"ping"}, receive {"m":"pong","hp":...}
//
// STATEFUL: Maintains local orderbook for each symbol and applies incremental
// updates. Snapshot received first, then deltas with increasing seqnum.
// =============================================================================

// AscendEXDepthData represents the orderbook data from AscendEX
type AscendEXDepthData struct {
	Ts     int64      `json:"ts"`      // Unix timestamp in milliseconds
	Seqnum int64      `json:"seqnum"`  // Sequence number for ordering updates
	Asks   [][]string `json:"asks"`    // [["price", "quantity"], ...]
	Bids   [][]string `json:"bids"`    // [["price", "quantity"], ...]
}

// AscendEXWsMessage represents a WebSocket message from AscendEX
type AscendEXWsMessage struct {
	M      string           `json:"m"`      // Message type: "depth", "pong", etc.
	Symbol string           `json:"symbol"` // Trading pair (e.g., "BTC/USDT" or "BTC-PERP")
	Data   json.RawMessage  `json:"data"`   // Raw depth data (parsed separately)
	Hp     int              `json:"hp"`     // Heartbeat payload (in pong messages)
}

// ascendexBook represents a single orderbook state (local cache)
type ascendexBook struct {
	bids map[string]float64 // price_string -> quantity
	asks map[string]float64 // price_string -> quantity
	seqnum int64            // Last applied sequence number
}

// AscendEXSpotParser implements ExchangeParser for AscendEX spot markets.
// STATEFUL: Maintains local orderbook and applies incremental delta updates.
type AscendEXSpotParser struct {
	books map[string]*ascendexBook // symbol -> book state
	mu    sync.Mutex
}

// NewAscendEXSpotParser creates a new AscendEX spot parser with state.
func NewAscendEXSpotParser() *AscendEXSpotParser {
	return &AscendEXSpotParser{
		books: make(map[string]*ascendexBook),
	}
}

// ============================================================================
// AscendEXSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for AscendEX spot.
// Returns newline-delimited JSON (one subscribe message per pair).
func (p *AscendEXSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC/USDT" (no change for spot)
		msg := map[string]interface{}{
			"op": "sub",
			"ch": "depth:" + symbol,
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("ascendex spot marshal: %w", err)
		}
		messages = append(messages, string(b))

		// AscendEX does NOT auto-send a snapshot on subscribe — must request explicitly.
		reqMsg := map[string]interface{}{
			"op":     "req",
			"action": "depth-snapshot",
			"args":   map[string]string{"symbol": symbol},
		}
		rb, err := json.Marshal(reqMsg)
		if err != nil {
			return nil, fmt.Errorf("ascendex spot snapshot req marshal: %w", err)
		}
		messages = append(messages, string(rb))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses an AscendEX spot WebSocket message into RawOrderbook.
// STATEFUL: Handles snapshot and delta updates based on seqnum.
// First message is a snapshot (full orderbook), subsequent messages are deltas.
func (p *AscendEXSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg AscendEXWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("ascendex spot unmarshal: %w", err)
	}

	// Skip non-depth messages (e.g., subscription confirmations, pongs)
	if msg.M != "depth" && msg.M != "depth-realtime" && msg.M != "depth-snapshot" && msg.M != "depth-snapshot-realtime" {
		return nil, nil
	}

	// Parse depth data
	var depthData AscendEXDepthData
	if err := json.Unmarshal(msg.Data, &depthData); err != nil {
		return nil, fmt.Errorf("ascendex spot depth unmarshal: %w", err)
	}

	symbol := p.GetPairSymbol(pair)
	if msg.Symbol != "" {
		symbol = msg.Symbol
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &ascendexBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
			seqnum: 0,
		}
		p.books[symbol] = book
	}

	// AscendEX distinguishes snapshots by the m field, not seqnum.
	isSnapshot := !exists || msg.M == "depth-snapshot" || msg.M == "depth-snapshot-realtime"

	// Drop stale/out-of-order deltas.
	if !isSnapshot && book.seqnum > 0 && depthData.Seqnum <= book.seqnum {
		return nil, nil // stale, drop
	}

	// Gap detection: seqnum must increment by exactly 1 for deltas.
	if !isSnapshot && book.seqnum > 0 && depthData.Seqnum > book.seqnum+1 {
		// Gap detected — clear book and wait for next snapshot.
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)
		book.seqnum = 0
		return nil, nil // skip this message, emit nothing until snapshot arrives
	}

	if isSnapshot {
		// Full snapshot: replace entire book
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)

		for _, level := range depthData.Bids {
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

		for _, level := range depthData.Asks {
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
	} else {
		// Delta update: apply changes to existing book
		// qty=0 means remove the level; qty>0 means upsert
		for _, level := range depthData.Bids {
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

		for _, level := range depthData.Asks {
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
	}

	book.seqnum = depthData.Seqnum

	// Build RawOrderbook from current book state
	return p.buildRawOrderbook(book, pair, &depthData), nil
}

// buildRawOrderbook converts internal ascendexBook state to a RawOrderbook.
// Sorts bids descending and asks ascending by price.
func (p *AscendEXSpotParser) buildRawOrderbook(book *ascendexBook, pair string, depth *AscendEXDepthData) *RawOrderbook {
	// Build bids slice sorted by price descending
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

	// Build asks slice sorted by price ascending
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

	// Parse timestamp (milliseconds)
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
		Exchange:       "ascendex",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for AscendEX spot
func (p *AscendEXSpotParser) GetWSURL() string {
	return "wss://ascendex.com/1/api/pro/v1/stream"
}

// GetMarketType returns the market type for AscendEX spot
func (p *AscendEXSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol returns the native exchange symbol for AscendEX spot.
// "BTC/USDT" -> "BTC/USDT" (no change for spot, uses forward slash)
func (p *AscendEXSpotParser) GetPairSymbol(pair string) string {
	return pair
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *AscendEXSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates AscendEX symbol → canonical pair map for spot.
// "BTC/USDT" → "BTC/USDT"
func (p *AscendEXSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// AppPinger interface implementation for AscendEX
// ============================================================================

// BuildPingMsg creates a ping message for AscendEX keepalive.
// Returns: {"op":"ping"}
// Implements AppPinger interface.
func (p *AscendEXSpotParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"op": "ping",
	}
	b, _ := json.Marshal(msg)
	return b
}

// IsPongMsg checks if the given message is a valid pong response.
// AscendEX sends: {"m":"pong","hp":...}
func (p *AscendEXSpotParser) IsPongMsg(data []byte) bool {
	var msg AscendEXWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}
	return msg.M == "pong"
}

// ============================================================================
// AscendEXPerpParser — Perpetual Futures (STATEFUL)
//
// AscendEX uses the SAME protocol for both spot and perp, with differences:
//   - WS endpoint: v2/stream instead of v1/stream
//   - Symbol format: "BTC-PERP" (hyphen-suffixed) instead of "BTC/USDT"
//   - Subscription: "depth:BTC-PERP" (same channel name, different symbol format)
//   - MarketType: "PERP" instead of "SPOT"
//
// Same snapshot/delta message format using seqnum.
// ============================================================================

// AscendEXPerpParser implements ExchangeParser for AscendEX perpetual markets.
// STATEFUL: Maintains local orderbook and applies incremental delta updates.
type AscendEXPerpParser struct {
	books map[string]*ascendexBook // symbol -> book state
	mu    sync.Mutex
}

// NewAscendEXPerpParser creates a new AscendEX perpetual parser with state.
func NewAscendEXPerpParser() *AscendEXPerpParser {
	return &AscendEXPerpParser{
		books: make(map[string]*ascendexBook),
	}
}

// BuildSubscribeMsg creates WebSocket subscription messages for AscendEX perpetuals.
func (p *AscendEXPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC-PERP"
		msg := map[string]interface{}{
			"op": "sub",
			"ch": "depth:" + symbol,
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("ascendex perp marshal: %w", err)
		}
		messages = append(messages, string(b))

		// AscendEX does NOT auto-send a snapshot on subscribe — must request explicitly.
		reqMsg := map[string]interface{}{
			"op":     "req",
			"action": "depth-snapshot",
			"args":   map[string]string{"symbol": symbol},
		}
		rb, err := json.Marshal(reqMsg)
		if err != nil {
			return nil, fmt.Errorf("ascendex perp snapshot req marshal: %w", err)
		}
		messages = append(messages, string(rb))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses an AscendEX perpetual WebSocket message into RawOrderbook.
// STATEFUL: Handles snapshot and delta updates.
func (p *AscendEXPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg AscendEXWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("ascendex perp unmarshal: %w", err)
	}

	// Skip non-depth messages (e.g., subscription confirmations, pongs)
	if msg.M != "depth" && msg.M != "depth-realtime" && msg.M != "depth-snapshot" && msg.M != "depth-snapshot-realtime" {
		return nil, nil
	}

	// Parse depth data
	var depthData AscendEXDepthData
	if err := json.Unmarshal(msg.Data, &depthData); err != nil {
		return nil, fmt.Errorf("ascendex perp depth unmarshal: %w", err)
	}

	symbol := p.GetPairSymbol(pair)
	if msg.Symbol != "" {
		symbol = msg.Symbol
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &ascendexBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
			seqnum: 0,
		}
		p.books[symbol] = book
	}

	// AscendEX distinguishes snapshots by the m field, not seqnum.
	isSnapshot := !exists || msg.M == "depth-snapshot" || msg.M == "depth-snapshot-realtime"

	// Drop stale/out-of-order deltas.
	if !isSnapshot && book.seqnum > 0 && depthData.Seqnum <= book.seqnum {
		return nil, nil // stale, drop
	}

	// Gap detection: seqnum must increment by exactly 1 for deltas.
	if !isSnapshot && book.seqnum > 0 && depthData.Seqnum > book.seqnum+1 {
		// Gap detected — clear book and wait for next snapshot.
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)
		book.seqnum = 0
		return nil, nil // skip this message, emit nothing until snapshot arrives
	}

	if isSnapshot {
		// Full snapshot: replace entire book
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)

		for _, level := range depthData.Bids {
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

		for _, level := range depthData.Asks {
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
	} else {
		// Delta update: apply changes
		for _, level := range depthData.Bids {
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

		for _, level := range depthData.Asks {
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
	}

	book.seqnum = depthData.Seqnum

	// Build RawOrderbook from current book state
	return p.buildRawOrderbook(book, pair, &depthData), nil
}

// buildRawOrderbook converts internal ascendexBook state to a RawOrderbook for perp.
func (p *AscendEXPerpParser) buildRawOrderbook(book *ascendexBook, pair string, depth *AscendEXDepthData) *RawOrderbook {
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

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "ascendex",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for AscendEX perpetuals
func (p *AscendEXPerpParser) GetWSURL() string {
	return "wss://ascendex.com/1/api/pro/v2/stream"
}

// GetMarketType returns the market type for AscendEX perpetuals
func (p *AscendEXPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to AscendEX perpetual symbol.
// "BTC/USDT" -> "BTC-PERP"
func (p *AscendEXPerpParser) GetPairSymbol(pair string) string {
	parts := strings.Split(pair, "/")
	if len(parts) >= 1 {
		return parts[0] + "-PERP"
	}
	return pair
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *AscendEXPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates AscendEX symbol → canonical pair map for perpetuals.
// "BTC-PERP" → "BTC/USDT"
func (p *AscendEXPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg creates a ping message for AscendEX perpetuals.
// Implements AppPinger interface.
func (p *AscendEXPerpParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"op": "ping",
	}
	b, _ := json.Marshal(msg)
	return b
}

// IsPongMsg checks if the given message is a valid pong response.
func (p *AscendEXPerpParser) IsPongMsg(data []byte) bool {
	var msg AscendEXWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}
	return msg.M == "pong"
}

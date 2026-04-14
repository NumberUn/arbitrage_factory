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
// Pionex Exchange Parser — STATEFUL (Delta-based updates)
//
// WS Endpoint: wss://ws.pionex.com/wsPub
//
// Market Type: SPOT only
//
// Subscription format (JSON):
// {"op":"SUBSCRIBE","topic":"DEPTH","symbol":"BTC_USDT","limit":20}
//
// Message format (SNAPSHOT):
// {
//   "topic": "DEPTH",
//   "symbol": "BTC_USDT",
//   "timestamp": 1654600034123,
//   "data": {
//     "bids": [["43400.00", "1.5"], ...],
//     "asks": [["43500.00", "0.8"], ...]
//   },
//   "type": "SNAPSHOT"
// }
//
// Message format (UPDATE):
// {
//   "topic": "DEPTH",
//   "symbol": "BTC_USDT",
//   "timestamp": 1654600034123,
//   "data": {
//     "bids": [["43400.00", "0.5"], ...],
//     "asks": [["43500.00", "0.0"], ...]
//   },
//   "type": "UPDATE"
// }
//
// STATEFUL: Snapshot replaces entire book, UPDATE applies delta.
// Delta updates: qty="0" means remove the price level.
//
// Ping/Keepalive: Send {"op":"PING"}, receive {"op":"PONG"}
// =============================================================================

// PionexDepthData represents the orderbook data from Pionex
type PionexDepthData struct {
	Bids [][]string `json:"bids"` // [["price", "quantity"], ...]
	Asks [][]string `json:"asks"` // [["price", "quantity"], ...]
}

// PionexWsMessage represents a WebSocket message from Pionex
type PionexWsMessage struct {
	Topic     string           `json:"topic"`     // "DEPTH" or "PONG"
	Op        string           `json:"op"`        // "PONG" for ping responses
	Symbol    string           `json:"symbol"`    // "BTC_USDT"
	Timestamp int64            `json:"timestamp"` // milliseconds
	Data      PionexDepthData  `json:"data"`      // bids/asks
	Type      string           `json:"type"`      // "SNAPSHOT" or "UPDATE"
}

// pionexBook represents a single orderbook state (local cache)
type pionexBook struct {
	bids map[string]float64 // price_string -> quantity
	asks map[string]float64 // price_string -> quantity
}

// PionexSpotParser implements ExchangeParser for Pionex spot markets.
// STATEFUL: Maintains local orderbook and applies incremental delta updates.
type PionexSpotParser struct {
	books map[string]*pionexBook // symbol -> book state
	mu    sync.Mutex
}

// NewPionexSpotParser creates a new Pionex spot parser with state.
func NewPionexSpotParser() *PionexSpotParser {
	return &PionexSpotParser{
		books: make(map[string]*pionexBook),
	}
}

// ============================================================================
// PionexSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for Pionex spot.
// Returns newline-delimited JSON (one subscribe message per pair).
func (p *PionexSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC_USDT"
		msg := map[string]interface{}{
			"op":     "SUBSCRIBE",
			"topic":  "DEPTH",
			"symbol": symbol,
			"limit":  20,
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("pionex spot marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a Pionex WebSocket message into RawOrderbook.
// STATEFUL: Handles both snapshot (type="SNAPSHOT") and delta (type="UPDATE").
// Snapshot: replaces entire local book for this symbol.
// Delta: applies incremental changes — qty=0 means delete level.
func (p *PionexSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg PionexWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("pionex spot unmarshal: %w", err)
	}

	// Handle PONG messages (ping responses)
	if msg.Op == "PONG" {
		return nil, nil
	}

	// Skip non-DEPTH messages (e.g., subscription responses)
	if msg.Topic != "DEPTH" {
		return nil, nil
	}

	// Ignore if type is not SNAPSHOT or UPDATE
	if msg.Type != "SNAPSHOT" && msg.Type != "UPDATE" {
		return nil, nil
	}

	symbol := msg.Symbol
	if symbol == "" {
		return nil, fmt.Errorf("pionex spot: missing symbol in message")
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &pionexBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
		}
		p.books[symbol] = book
	}

	if msg.Type == "SNAPSHOT" {
		// Full snapshot: replace entire book
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)

		for _, level := range msg.Data.Bids {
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

		for _, level := range msg.Data.Asks {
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
		for _, level := range msg.Data.Bids {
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

		for _, level := range msg.Data.Asks {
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

	// Build RawOrderbook from current book state
	return p.buildRawOrderbook(book, pair, &msg), nil
}

// buildRawOrderbook converts internal pionexBook state to a RawOrderbook.
// Sorts bids descending and asks ascending by price.
func (p *PionexSpotParser) buildRawOrderbook(book *pionexBook, pair string, depth *PionexWsMessage) *RawOrderbook {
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

	// Parse timestamp (milliseconds to time.Time)
	var tsExchange time.Time
	if depth.Timestamp > 0 {
		// Pionex sends timestamp in milliseconds
		sec := depth.Timestamp / 1000
		msec := depth.Timestamp % 1000
		tsExchange = time.Unix(sec, msec*1e6)
	}

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "pionex",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for Pionex
func (p *PionexSpotParser) GetWSURL() string {
	return "wss://ws.pionex.com/wsPub"
}

// GetMarketType returns the market type for Pionex spot
func (p *PionexSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to Pionex symbol.
// "BTC/USDT" -> "BTC_USDT" (underscore separator)
func (p *PionexSpotParser) GetPairSymbol(pair string) string {
	// Replace "/" with "_" to match Pionex's naming convention
	return strings.ReplaceAll(pair, "/", "_")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *PionexSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Pionex symbol → canonical pair map for spot.
// "BTC_USDT" → "BTC/USDT"
func (p *PionexSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// AppPinger interface implementation for Pionex
// ============================================================================

// BuildPingMsg creates a PING message for Pionex keepalive.
// Returns: {"op":"PING"}
// Implements AppPinger interface.
func (p *PionexSpotParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"op": "PING",
	}
	b, _ := json.Marshal(msg)
	return b
}

// IsPongMsg checks if the given message is a valid PONG response.
// Pionex sends: {"op":"PONG"}
func (p *PionexSpotParser) IsPongMsg(data []byte) bool {
	var msg PionexWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}
	return msg.Op == "PONG"
}

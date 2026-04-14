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
// EXMO Exchange Parser — STATEFUL (Delta-based updates)
//
// WS Endpoint: wss://ws-api.exmo.com:443/v1/public
//
// Market Types: SPOT only (no perpetuals)
//
// Subscription format (JSON):
// {"method":"subscribe","topics":["spot/order_book_snapshots:BTC_USDT"]}
//
// For incremental updates, also subscribe to:
// {"method":"subscribe","topics":["spot/order_book_updates:BTC_USDT"]}
//
// Message format:
// {
//   "ts": 1654600034,
//   "event": "update",
//   "topic": "spot/order_book_snapshots:BTC_USDT" or "spot/order_book_updates:BTC_USDT",
//   "data": {
//     "ask": [["43500", "1.5", "43500"], ...],     // [price_string, qty_string, amount_string]
//     "bid": [["43400", "2.1", "43400"], ...]
//   }
// }
//
// STATEFUL: Uses snapshots for initial state and updates for incremental deltas.
// Snapshot topic: spot/order_book_snapshots
// Update topic: spot/order_book_updates
//
// Ping/Keepalive: EXMO sends server pings; gorilla/websocket handles pong automatically.
// =============================================================================

// EXMOOrderbookData represents the data field from EXMO orderbook messages
type EXMOOrderbookData struct {
	Ask [][]string `json:"ask"` // [["price", "qty", "amount"], ...]
	Bid [][]string `json:"bid"` // [["price", "qty", "amount"], ...]
}

// EXMOWsMessage represents a WebSocket message from EXMO
type EXMOWsMessage struct {
	Ts    int64             `json:"ts"`     // Unix timestamp
	Event string            `json:"event"`  // "update", "subscribe", etc
	Topic string            `json:"topic"`  // "spot/order_book_snapshots:BTC_USDT" or "spot/order_book_updates:BTC_USDT"
	Data  EXMOOrderbookData `json:"data"`   // orderbook data
}

// exmoBook represents a single orderbook state (local cache)
type exmoBook struct {
	bids map[string]float64 // price_string -> quantity
	asks map[string]float64 // price_string -> quantity
}

// EXMOSpotParser implements ExchangeParser for EXMO spot markets.
// STATEFUL: Maintains local orderbook and applies incremental delta updates.
type EXMOSpotParser struct {
	books map[string]*exmoBook // symbol -> book state
	mu    sync.Mutex
}

// NewEXMOSpotParser creates a new EXMO spot parser with state.
func NewEXMOSpotParser() *EXMOSpotParser {
	return &EXMOSpotParser{
		books: make(map[string]*exmoBook),
	}
}

// ============================================================================
// EXMOSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for EXMO spot.
// Returns a single JSON message subscribing to both snapshots and updates for all pairs.
func (p *EXMOSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	topics := make([]string, 0, len(pairs)*2)

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC_USDT"
		// Subscribe to both snapshots (initial state) and updates (deltas)
		topics = append(topics, "spot/order_book_snapshots:"+symbol)
		topics = append(topics, "spot/order_book_updates:"+symbol)
	}

	msg := map[string]interface{}{
		"method": "subscribe",
		"topics": topics,
	}

	b, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("exmo spot marshal: %w", err)
	}

	return b, nil
}

// ParseMessage parses an EXMO WebSocket message into RawOrderbook.
// STATEFUL: Handles both snapshot and update messages.
// Snapshot: replaces entire local book for this symbol.
// Update: applies incremental changes (like WhiteBIT delta).
func (p *EXMOSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg EXMOWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("exmo spot unmarshal: %w", err)
	}

	// Skip non-update messages (e.g., subscription confirmations)
	if msg.Event != "update" {
		return nil, nil
	}

	// Extract symbol from topic (e.g., "spot/order_book_snapshots:BTC_USDT" -> "BTC_USDT")
	var symbol string
	parts := strings.Split(msg.Topic, ":")
	if len(parts) >= 2 {
		symbol = parts[1]
	} else {
		symbol = p.GetPairSymbol(pair)
	}

	// Determine if this is a snapshot (topic contains "snapshots") or update (topic contains "updates")
	isSnapshot := strings.Contains(msg.Topic, "snapshots")

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &exmoBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
		}
		p.books[symbol] = book
	}

	if isSnapshot {
		// Full snapshot: replace entire book
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)

		for _, level := range msg.Data.Bid {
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

		for _, level := range msg.Data.Ask {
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
		for _, level := range msg.Data.Bid {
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

		for _, level := range msg.Data.Ask {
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
	return p.buildRawOrderbook(book, pair, msg.Ts), nil
}

// buildRawOrderbook converts internal exmoBook state to a RawOrderbook.
// Sorts bids descending and asks ascending by price.
func (p *EXMOSpotParser) buildRawOrderbook(book *exmoBook, pair string, tsUnix int64) *RawOrderbook {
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

	// Parse timestamp
	tsExchange := time.Unix(tsUnix, 0)

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "exmo",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for EXMO
func (p *EXMOSpotParser) GetWSURL() string {
	return "wss://ws-api.exmo.com:443/v1/public"
}

// GetMarketType returns the market type for EXMO spot
func (p *EXMOSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to EXMO symbol.
// "BTC/USDT" -> "BTC_USDT" (underscore separator, like WhiteBIT)
func (p *EXMOSpotParser) GetPairSymbol(pair string) string {
	// Replace "/" with "_" to match EXMO's naming convention
	return strings.ReplaceAll(pair, "/", "_")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *EXMOSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates EXMO symbol → canonical pair map for spot.
// "BTC_USDT" → "BTC/USDT"
func (p *EXMOSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// AppPinger interface implementation for EXMO
// ============================================================================

// BuildPingMsg creates a ping message for EXMO keepalive.
// EXMO server sends pings; gorilla/websocket handles pong automatically.
// This is a placeholder in case explicit ping is needed in future.
func (p *EXMOSpotParser) BuildPingMsg() []byte {
	// EXMO handles pings server-side; gorilla/websocket automatically responds with pong
	// Return empty; not used in current implementation
	return []byte("")
}

// IsPongMsg checks if the given message is a valid pong response.
// For EXMO, pong is handled automatically by gorilla/websocket.
// This is a placeholder for interface compatibility.
func (p *EXMOSpotParser) IsPongMsg(data []byte) bool {
	// EXMO pings are handled transparently by gorilla/websocket
	// Return false; not used in current implementation
	return false
}

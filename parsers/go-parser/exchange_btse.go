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
// BTSE Exchange Parser — STATEFUL (Delta-based updates)
//
// WS Endpoints:
//   Spot: wss://ws.btse.com/ws/oss/spot
//   Futures (Perpetual): wss://ws.btse.com/ws/oss/futures
//
// Market Types: SPOT and PERP (perpetual futures)
//
// Subscription format (JSON):
// {"op":"subscribe","args":["orderBookL2Api:BTC-USD_0"]}
//   - Spot symbols: "BTC-USD" or "BTC-USDT"
//   - Futures symbols: "BTC-USD" with suffix "_0" for perpetual
//
// Message format:
// {
//   "topic": "orderBookL2Api:BTC-USD_0",
//   "data": {
//     "buyQuote": [{"price": "43400", "size": "1.5"}, ...],
//     "sellQuote": [{"price": "43500", "size": "0.8"}, ...],
//     "timestamp": 1654600034123,
//     "symbol": "BTC-USD"
//   }
// }
//
// First message: type:"snapshot", subsequent: type:"delta"
// Size "0" in delta means remove that price level.
//
// Ping/Pong: Send {"op":"ping"}, receive {"op":"pong"}
// =============================================================================

// BTSEOrderData represents the orderbook data from BTSE
type BTSEOrderData struct {
	BuyQuote  []BTSEPriceLevel `json:"buyQuote"`  // bids
	SellQuote []BTSEPriceLevel `json:"sellQuote"` // asks
	Timestamp int64            `json:"timestamp"` // milliseconds since epoch
	Symbol    string           `json:"symbol"`
	Type      string           `json:"type"` // "snapshot" or "delta"
}

// BTSEPriceLevel represents a single price level [price, size]
type BTSEPriceLevel struct {
	Price string `json:"price"`
	Size  string `json:"size"`
}

// BTSEWsMessage represents a WebSocket message from BTSE
type BTSEWsMessage struct {
	Op    string        `json:"op"`    // "ping", "pong", "subscribe"
	Topic string        `json:"topic"` // "orderBookL2Api:BTC-USD_0"
	Args  []string      `json:"args"`  // subscription arguments
	Data  BTSEOrderData `json:"data"`  // orderbook data
}

// btseBook represents a single orderbook state (local cache)
type btseBook struct {
	bids map[string]float64 // price_string -> quantity
	asks map[string]float64 // price_string -> quantity
}

// =============================================================================
// BTSESpotParser — Spot Markets (STATEFUL)
// =============================================================================

// BTSESpotParser implements ExchangeParser for BTSE spot markets.
// STATEFUL: Maintains local orderbook and applies incremental delta updates.
type BTSESpotParser struct {
	books map[string]*btseBook // symbol -> book state
	mu    sync.Mutex
}

// NewBTSESpotParser creates a new BTSE spot parser with state.
func NewBTSESpotParser() *BTSESpotParser {
	return &BTSESpotParser{
		books: make(map[string]*btseBook),
	}
}

// BuildSubscribeMsg creates WebSocket subscription messages for BTSE spot.
// Returns a single JSON message subscribing to multiple pairs.
func (p *BTSESpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	args := make([]string, len(pairs))
	for i, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC-USDT"
		args[i] = "orderBookL2Api:" + symbol
	}

	msg := map[string]interface{}{
		"op":   "subscribe",
		"args": args,
	}

	b, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("btse spot marshal: %w", err)
	}

	return b, nil
}

// ParseMessage parses a BTSE WebSocket message into RawOrderbook.
// STATEFUL: Handles both snapshot (first message) and delta (subsequent messages).
// Snapshot: replaces entire local book for this symbol.
// Delta: applies incremental changes — size=0 means delete level.
func (p *BTSESpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg BTSEWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("btse spot unmarshal: %w", err)
	}

	// Skip non-orderbook messages (e.g., pong, subscription confirmations)
	if msg.Op != "" || msg.Data.Symbol == "" {
		if msg.Op == "pong" {
			return nil, nil // ignore pongs
		}
		return nil, nil // skip non-orderbook messages
	}

	// Get the symbol from the message
	symbol := msg.Data.Symbol
	if symbol == "" {
		symbol = p.GetPairSymbol(pair)
	}

	// Determine if this is a snapshot or delta
	isSnapshot := msg.Data.Type == "snapshot"

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &btseBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
		}
		p.books[symbol] = book
	}

	if isSnapshot {
		// Full snapshot: replace entire book
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)

		// Process buyQuote (bids)
		for _, level := range msg.Data.BuyQuote {
			qty, err := strconv.ParseFloat(level.Size, 64)
			if err != nil {
				continue
			}
			if qty > 0 {
				book.bids[level.Price] = qty
			}
		}

		// Process sellQuote (asks)
		for _, level := range msg.Data.SellQuote {
			qty, err := strconv.ParseFloat(level.Size, 64)
			if err != nil {
				continue
			}
			if qty > 0 {
				book.asks[level.Price] = qty
			}
		}
	} else {
		// Delta update: apply changes to existing book
		// size=0 means remove the level; size>0 means upsert
		for _, level := range msg.Data.BuyQuote {
			qty, err := strconv.ParseFloat(level.Size, 64)
			if err != nil {
				continue
			}
			if qty == 0 {
				delete(book.bids, level.Price)
			} else {
				book.bids[level.Price] = qty
			}
		}

		for _, level := range msg.Data.SellQuote {
			qty, err := strconv.ParseFloat(level.Size, 64)
			if err != nil {
				continue
			}
			if qty == 0 {
				delete(book.asks, level.Price)
			} else {
				book.asks[level.Price] = qty
			}
		}
	}

	// Build RawOrderbook from current book state
	return p.buildRawOrderbook(book, pair, &msg.Data), nil
}

// buildRawOrderbook converts internal btseBook state to a RawOrderbook.
// Sorts bids descending and asks ascending by price.
func (p *BTSESpotParser) buildRawOrderbook(book *btseBook, pair string, orderData *BTSEOrderData) *RawOrderbook {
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

	// Parse timestamp (milliseconds to seconds and nanoseconds)
	var tsExchange time.Time
	if orderData.Timestamp > 0 {
		tsExchange = time.UnixMilli(orderData.Timestamp)
	}

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "btse",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for BTSE spot
func (p *BTSESpotParser) GetWSURL() string {
	return "wss://ws.btse.com/ws/oss/spot"
}

// GetMarketType returns the market type for BTSE spot
func (p *BTSESpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to BTSE symbol.
// "BTC/USDT" -> "BTC-USDT", "BTC/USD" -> "BTC-USD"
func (p *BTSESpotParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "-")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *BTSESpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates BTSE symbol → canonical pair map for spot.
// "BTC-USDT" → "BTC/USDT"
func (p *BTSESpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// AppPinger interface implementation for BTSE spot
// ============================================================================

// BuildPingMsg creates a ping message for BTSE keepalive.
// Returns: {"op":"ping"}
// Implements AppPinger interface.
func (p *BTSESpotParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"op": "ping",
	}
	b, _ := json.Marshal(msg)
	return b
}

// IsPongMsg checks if the given message is a valid pong response.
// BTSE sends: {"op":"pong"}
func (p *BTSESpotParser) IsPongMsg(data []byte) bool {
	var msg BTSEWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}
	return msg.Op == "pong"
}

// =============================================================================
// BTSEPerpParser — Perpetual Futures (STATEFUL)
//
// BTSE uses a separate WebSocket endpoint for perpetuals:
// wss://ws.btse.com/ws/oss/futures
//
// The subscription and message format is identical to spot, but:
//   - Symbol format: "BTC-USD" with suffix "_0" for perpetual
//   - MarketType: "PERP" instead of "SPOT"
//   - QuoteAsset: typically "USD" for perpetual (USD-margined)
// =============================================================================

// BTSEPerpParser implements ExchangeParser for BTSE perpetual markets.
// STATEFUL: Maintains local orderbook and applies incremental delta updates.
type BTSEPerpParser struct {
	books map[string]*btseBook // symbol -> book state
	mu    sync.Mutex
}

// NewBTSEPerpParser creates a new BTSE perp parser with state.
func NewBTSEPerpParser() *BTSEPerpParser {
	return &BTSEPerpParser{
		books: make(map[string]*btseBook),
	}
}

// BuildSubscribeMsg creates WebSocket subscription messages for BTSE perp.
// Adds "_0" suffix to symbol for perpetual markets.
func (p *BTSEPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	args := make([]string, len(pairs))
	for i, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USD" -> "BTC-USD_0"
		args[i] = "orderBookL2Api:" + symbol
	}

	msg := map[string]interface{}{
		"op":   "subscribe",
		"args": args,
	}

	b, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("btse perp marshal: %w", err)
	}

	return b, nil
}

// ParseMessage parses a BTSE perp WebSocket message into RawOrderbook.
// STATEFUL: Handles both snapshot and delta updates.
func (p *BTSEPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg BTSEWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("btse perp unmarshal: %w", err)
	}

	// Skip non-orderbook messages
	if msg.Op != "" || msg.Data.Symbol == "" {
		if msg.Op == "pong" {
			return nil, nil
		}
		return nil, nil
	}

	// Get the symbol from the message
	symbol := msg.Data.Symbol
	if symbol == "" {
		symbol = p.GetPairSymbol(pair)
	}

	// Determine if this is a snapshot or delta
	isSnapshot := msg.Data.Type == "snapshot"

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &btseBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
		}
		p.books[symbol] = book
	}

	if isSnapshot {
		// Full snapshot: replace entire book
		book.bids = make(map[string]float64)
		book.asks = make(map[string]float64)

		for _, level := range msg.Data.BuyQuote {
			qty, err := strconv.ParseFloat(level.Size, 64)
			if err != nil {
				continue
			}
			if qty > 0 {
				book.bids[level.Price] = qty
			}
		}

		for _, level := range msg.Data.SellQuote {
			qty, err := strconv.ParseFloat(level.Size, 64)
			if err != nil {
				continue
			}
			if qty > 0 {
				book.asks[level.Price] = qty
			}
		}
	} else {
		// Delta update: size=0 means remove, size>0 means upsert
		for _, level := range msg.Data.BuyQuote {
			qty, err := strconv.ParseFloat(level.Size, 64)
			if err != nil {
				continue
			}
			if qty == 0 {
				delete(book.bids, level.Price)
			} else {
				book.bids[level.Price] = qty
			}
		}

		for _, level := range msg.Data.SellQuote {
			qty, err := strconv.ParseFloat(level.Size, 64)
			if err != nil {
				continue
			}
			if qty == 0 {
				delete(book.asks, level.Price)
			} else {
				book.asks[level.Price] = qty
			}
		}
	}

	// Build RawOrderbook from current book state
	return p.buildRawOrderbook(book, pair, &msg.Data), nil
}

// buildRawOrderbook converts internal btseBook state to a RawOrderbook for perp.
func (p *BTSEPerpParser) buildRawOrderbook(book *btseBook, pair string, orderData *BTSEOrderData) *RawOrderbook {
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
	if orderData.Timestamp > 0 {
		tsExchange = time.UnixMilli(orderData.Timestamp)
	}

	return &RawOrderbook{
		Exchange:       "btse",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     "USD",
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for BTSE perpetuals
func (p *BTSEPerpParser) GetWSURL() string {
	return "wss://ws.btse.com/ws/oss/futures"
}

// GetMarketType returns the market type for BTSE perpetuals
func (p *BTSEPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to BTSE perpetual symbol.
// "BTC/USD" -> "BTC-USD_0" (with "_0" suffix for perpetual)
func (p *BTSEPerpParser) GetPairSymbol(pair string) string {
	base := strings.ReplaceAll(pair, "/", "-")
	return base + "_0"
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *BTSEPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates BTSE symbol → canonical pair map for perpetuals.
// "BTC-USD_0" → "BTC/USD"
func (p *BTSEPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg creates a ping message for BTSE keepalive.
// Implements AppPinger interface.
func (p *BTSEPerpParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"op": "ping",
	}
	b, _ := json.Marshal(msg)
	return b
}

// IsPongMsg checks if the given message is a valid pong response.
func (p *BTSEPerpParser) IsPongMsg(data []byte) bool {
	var msg BTSEWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}
	return msg.Op == "pong"
}

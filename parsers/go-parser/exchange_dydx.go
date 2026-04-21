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
// dYdX v4 Perpetuals Exchange Parser — STATEFUL
//
// WS Endpoint: wss://indexer.dydx.trade/v4/ws
// Symbol format: BTC-USD, ETH-USD (dash separator, perpetuals only)
// Canonical pair format: BTC/USD, ETH/USD
//
// Subscribe message (one per pair):
//   {"type":"subscribe","channel":"v4_orderbook","id":"BTC-USD","batched":true}
//
// Response types:
//   1. "subscribed" — initial FULL snapshot:
//      contents.bids = [{"price":"26854.0","size":"0.556"}, ...]
//      contents.asks = [{"price":"26860.0","size":"1.2"}, ...]
//      → Clear local book, rebuild from scratch.
//
//   2. "channel_data" — single incremental delta:
//      contents.bids = [["26854.0","0.556"]]  (array format)
//      contents.asks = [["26860.0","0"]]       ← size "0" means DELETE
//      → Apply delta: upsert by price, delete if size==0.
//
//   3. "channel_batch_data" — array of deltas (when batched:true):
//      contents = [{"bids":[...],"asks":[...]}, {"bids":[...],"asks":[...]}]
//      → Apply ALL deltas sequentially (not just last!).
//
// CRITICAL: dYdX sends DELTAS, not full snapshots. Parser MUST maintain
// local order book state per symbol and apply updates incrementally.
// size="0" in a delta means REMOVE that price level.
//
// Keepalive: send {"type":"ping"} periodically.
// Market type: PERP only. Quote asset: USD (USDC-settled).
// Source: https://dydx.exchange/v4/ws-documentation
// =============================================================================

// dydxLevel stores size and offset for a price level
type dydxLevel struct {
	size   float64
	offset int64
}

// dydxBook represents the local state of an order book for a single symbol
type dydxBook struct {
	bids        map[string]dydxLevel // price_string → {size, offset}
	asks        map[string]dydxLevel // price_string → {size, offset}
	hasSnapshot bool
}

// DYDXParser implements ExchangeParser interface for dYdX v4 perpetuals.
// STATEFUL: maintains local order books per symbol for incremental updates.
type DYDXParser struct {
	mu       sync.Mutex
	books    map[string]*dydxBook // dydx symbol (e.g. "BTC-USD") → book
	deltaSeq int64                // monotonically increasing, assigned to delta-updated levels
}

// NewDYDXParser creates a new dYdX parser with initialized state.
func NewDYDXParser() *DYDXParser {
	return &DYDXParser{
		books: make(map[string]*dydxBook),
	}
}

// DYDXOrderbookContents represents the contents field with bids/asks
type DYDXOrderbookContents struct {
	Bids []json.RawMessage `json:"bids"`
	Asks []json.RawMessage `json:"asks"`
}

// DYDXMessage represents a dYdX v4 WebSocket message
type DYDXMessage struct {
	Type     string          `json:"type"`     // "subscribed" | "channel_data" | "channel_batch_data"
	Channel  string          `json:"channel"`  // "v4_orderbook"
	ID       string          `json:"id"`       // "BTC-USD"
	Contents json.RawMessage `json:"contents"` // raw JSON
}

// BuildSubscribeMsg creates WebSocket subscription messages for dYdX v4
// Returns newline-delimited JSON (one message per pair)
func (p *DYDXParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		msg := map[string]interface{}{
			"type":    "subscribe",
			"channel": "v4_orderbook",
			"id":      symbol,
			"batched": true,
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("dydx marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a dYdX v4 WebSocket message into RawOrderbook
func (p *DYDXParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg DYDXMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("dydx unmarshal: %w", err)
	}

	switch msg.Type {
	case "subscribed":
		return p.handleSubscribed(msg, pair)
	case "channel_data":
		return p.handleChannelData(msg, pair)
	case "channel_batch_data":
		return p.handleChannelBatchData(msg, pair)
	default:
		// ping, pong, unsubscribed, connected, error — skip
		return nil, nil
	}
}

// handleSubscribed processes the initial full snapshot.
// Clears local book and rebuilds from {"price":"...","size":"..."} objects.
func (p *DYDXParser) handleSubscribed(msg DYDXMessage, pair string) (*RawOrderbook, error) {
	var contents DYDXOrderbookContents
	if err := json.Unmarshal(msg.Contents, &contents); err != nil {
		return nil, fmt.Errorf("dydx subscribed unmarshal: %w", err)
	}

	symbol := p.GetPairSymbol(pair)

	p.mu.Lock()
	defer p.mu.Unlock()

	// Clear and rebuild book
	book := &dydxBook{
		bids: make(map[string]dydxLevel, len(contents.Bids)),
		asks: make(map[string]dydxLevel, len(contents.Asks)),
	}

	for _, raw := range contents.Bids {
		price, size, offset := p.parseSubscribedLevel(raw)
		if price != "" && size > 0 {
			book.bids[price] = dydxLevel{size: size, offset: offset}
		}
	}

	for _, raw := range contents.Asks {
		price, size, offset := p.parseSubscribedLevel(raw)
		if price != "" && size > 0 {
			book.asks[price] = dydxLevel{size: size, offset: offset}
		}
	}

	var maxOff int64
	for _, lvl := range book.bids {
		if lvl.offset > maxOff {
			maxOff = lvl.offset
		}
	}
	for _, lvl := range book.asks {
		if lvl.offset > maxOff {
			maxOff = lvl.offset
		}
	}
	p.deltaSeq = maxOff + 1
	book.hasSnapshot = true
	p.books[symbol] = book

	return p.buildOrderbookFromState(symbol, pair), nil
}

// handleChannelData processes a single incremental delta.
// Format: contents.bids = [["price","size"]], size "0" = delete.
func (p *DYDXParser) handleChannelData(msg DYDXMessage, pair string) (*RawOrderbook, error) {
	var contents DYDXOrderbookContents
	if err := json.Unmarshal(msg.Contents, &contents); err != nil {
		return nil, fmt.Errorf("dydx channel_data unmarshal: %w", err)
	}

	symbol := p.GetPairSymbol(pair)

	p.mu.Lock()
	defer p.mu.Unlock()

	book := p.getOrCreateBook(symbol)
	if !book.hasSnapshot {
		return nil, nil
	}
	p.applyDelta(book, contents)

	return p.buildOrderbookFromState(symbol, pair), nil
}

// handleChannelBatchData processes an array of deltas (batched mode).
// Applies ALL deltas in sequence — not just the last one.
func (p *DYDXParser) handleChannelBatchData(msg DYDXMessage, pair string) (*RawOrderbook, error) {
	var batch []DYDXOrderbookContents
	if err := json.Unmarshal(msg.Contents, &batch); err != nil {
		return nil, fmt.Errorf("dydx batch unmarshal: %w", err)
	}

	if len(batch) == 0 {
		return nil, nil
	}

	symbol := p.GetPairSymbol(pair)

	p.mu.Lock()
	defer p.mu.Unlock()

	book := p.getOrCreateBook(symbol)
	if !book.hasSnapshot {
		return nil, nil
	}

	// Apply ALL deltas in order
	for _, delta := range batch {
		p.applyDelta(book, delta)
	}

	return p.buildOrderbookFromState(symbol, pair), nil
}

// applyDelta applies incremental bid/ask updates to the local book.
// size == 0 → remove level. size > 0 → upsert level with p.deltaSeq++ as offset.
// MUST be called while holding p.mu lock.
func (p *DYDXParser) applyDelta(book *dydxBook, delta DYDXOrderbookContents) {
	for _, raw := range delta.Bids {
		price, size, _ := p.parseDeltaLevel(raw)
		if price == "" {
			continue
		}
		if size == 0 {
			delete(book.bids, price)
		} else {
			book.bids[price] = dydxLevel{size: size, offset: p.deltaSeq}
			p.deltaSeq++
		}
	}

	for _, raw := range delta.Asks {
		price, size, _ := p.parseDeltaLevel(raw)
		if price == "" {
			continue
		}
		if size == 0 {
			delete(book.asks, price)
		} else {
			book.asks[price] = dydxLevel{size: size, offset: p.deltaSeq}
			p.deltaSeq++
		}
	}
}

// parseSubscribedLevel parses {"price":"26854.0","size":"0.556","offset":"..."} object format.
func (p *DYDXParser) parseSubscribedLevel(raw json.RawMessage) (string, float64, int64) {
	var level struct {
		Price  string `json:"price"`
		Size   string `json:"size"`
		Offset string `json:"offset"`
	}
	if err := json.Unmarshal(raw, &level); err != nil {
		return "", 0, 0
	}
	size, err := strconv.ParseFloat(level.Size, 64)
	if err != nil {
		return "", 0, 0
	}
	var offset int64
	if level.Offset != "" {
		offset, _ = strconv.ParseInt(level.Offset, 10, 64)
	}
	return level.Price, size, offset
}

// parseDeltaLevel parses ["price","size"] or ["price","size","offset"] array format from channel_data/batch.
func (p *DYDXParser) parseDeltaLevel(raw json.RawMessage) (string, float64, int64) {
	var arr []string
	if err := json.Unmarshal(raw, &arr); err != nil || len(arr) < 2 {
		return "", 0, 0
	}
	size, err := strconv.ParseFloat(arr[1], 64)
	if err != nil {
		return "", 0, 0
	}
	var offset int64
	if len(arr) >= 3 {
		offset, _ = strconv.ParseInt(arr[2], 10, 64)
	}
	return arr[0], size, offset
}

// getOrCreateBook returns the book for a symbol, creating an empty one if needed.
// MUST be called while holding p.mu lock.
func (p *DYDXParser) getOrCreateBook(symbol string) *dydxBook {
	book, ok := p.books[symbol]
	if !ok {
		book = &dydxBook{
			bids: make(map[string]dydxLevel),
			asks: make(map[string]dydxLevel),
		}
		p.books[symbol] = book
	}
	return book
}

// sortedLevel is a temporary struct for sorting and uncrossing with offset info.
type sortedLevel struct {
	price  float64
	size   float64
	offset int64
}

// buildOrderbookFromState constructs a RawOrderbook from the current local book.
// Applies uncrossing logic to remove crossed levels.
// MUST be called while holding p.mu lock.
func (p *DYDXParser) buildOrderbookFromState(symbol, pair string) *RawOrderbook {
	book := p.books[symbol]

	// Build sorted bid levels with offsets
	bids := make([]sortedLevel, 0, len(book.bids))
	for priceStr, level := range book.bids {
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil || level.size <= 0 {
			continue
		}
		bids = append(bids, sortedLevel{price: price, size: level.size, offset: level.offset})
	}

	// Build sorted ask levels with offsets
	asks := make([]sortedLevel, 0, len(book.asks))
	for priceStr, level := range book.asks {
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil || level.size <= 0 {
			continue
		}
		asks = append(asks, sortedLevel{price: price, size: level.size, offset: level.offset})
	}

	// Sort: bids descending, asks ascending
	sort.Slice(bids, func(i, j int) bool { return bids[i].price > bids[j].price })
	sort.Slice(asks, func(i, j int) bool { return asks[i].price < asks[j].price })

	// Uncross: while best_bid >= best_ask, remove the stale side (lower offset = last updated earlier)
	for len(bids) > 0 && len(asks) > 0 && bids[0].price >= asks[0].price {
		if bids[0].offset < asks[0].offset {
			// bid is stale (lower offset), remove
			bids = bids[1:]
		} else if bids[0].offset > asks[0].offset {
			// ask is stale (lower offset), remove
			asks = asks[1:]
		} else {
			// Equal offsets: remove smaller size, or both if equal
			if bids[0].size < asks[0].size {
				bids = bids[1:]
			} else if bids[0].size > asks[0].size {
				asks = asks[1:]
			} else {
				// Equal size and offset: remove both
				bids = bids[1:]
				asks = asks[1:]
			}
		}
	}

	if len(bids) == 0 || len(asks) == 0 {
		return nil
	}

	// Convert sorted levels back to OrderLevel slices
	bidLevels := make([]OrderLevel, 0, len(bids))
	for _, level := range bids {
		bidLevels = append(bidLevels, OrderLevel{Price: level.price, Qty: level.size})
	}

	askLevels := make([]OrderLevel, 0, len(asks))
	for _, level := range asks {
		askLevels = append(askLevels, OrderLevel{Price: level.price, Qty: level.size})
	}

	if len(bidLevels) > 0 && len(askLevels) > 0 && bidLevels[0].Price >= askLevels[0].Price {
		return nil
	}

	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "dydx",
		Pair:           pair,
		TsExchange:     time.Time{},
		Bids:           bidLevels,
		Asks:           askLevels,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0, // dYdX: DEX on Cosmos, no timestamps, irregular push. Rely on ts_local only.
	}
}

// GetWSURL returns the WebSocket URL for dYdX v4
func (p *DYDXParser) GetWSURL() string {
	return "wss://indexer.dydx.trade/v4/ws"
}

// GetMarketType returns the market type for dYdX (perpetuals only)
func (p *DYDXParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts normalized pair to dYdX format
// "BTC/USD" -> "BTC-USD"
func (p *DYDXParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "-")
}

// BuildStreamURL returns baseURL unchanged (dYdX uses SUBSCRIBE messages)
func (p *DYDXParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates dYdX symbol → canonical pair map
// "BTC-USD" → "BTC/USD"
func (p *DYDXParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		m[p.GetPairSymbol(pair)] = pair
	}
	return m
}

// BuildPingMsg returns {"type":"ping"} for dYdX keepalive
func (p *DYDXParser) BuildPingMsg() []byte {
	return []byte(`{"type":"ping"}`)
}

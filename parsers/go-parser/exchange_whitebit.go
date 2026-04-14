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
// WhiteBIT Exchange Parser — STATEFUL (Delta-based updates)
//
// WS Endpoint: wss://api.whitebit.com/ws
//
// Market Types: SPOT and PERP (perpetual futures)
//
// Subscription format (newline-delimited JSON):
// {"id":1,"method":"depth_subscribe","params":["BTC_USDT",20,"0",true]}
// Params: [market, limit, price_interval, multiple_sub_flag]
//   - market: "BTC_USDT" (spot) or "BTC_PERP" (perpetual)
//   - limit: 20 (depth levels)
//   - price_interval: "0" (no price grouping)
//   - multiple_sub_flag: true (allows multiple subs on same connection)
//
// Message format:
// {
//   "id": null,
//   "method": "depth_update",
//   "params": [
//     true,                                    // params[0]: true=snapshot, false=delta
//     {
//       "asks": [["30740.00", "0.317"], ...],
//       "bids": [["30736.00", "0.048"], ...],
//       "timestamp": 1689152421.692,
//       "event_time": "2024-01-02T00:00:00.692Z"
//     },                                       // params[1]: orderbook object
//     "BTC_USDT"                              // params[2]: market name
//   ]
// }
//
// STATEFUL: Snapshot replaces entire book, delta applies incremental changes.
// Delta updates: amount="0" means remove the price level.
//
// Ping/Keepalive: Send {"id":0,"method":"server.ping","params":[]}, expect pong.
// =============================================================================

// WhiteBITDepthUpdate represents the orderbook data from WhiteBIT
type WhiteBITDepthUpdate struct {
	Asks      [][]string `json:"asks"`      // [["price", "quantity"], ...]
	Bids      [][]string `json:"bids"`      // [["price", "quantity"], ...]
	Timestamp float64    `json:"timestamp"` // seconds with decimal milliseconds
	EventTime float64    `json:"event_time"` // Unix timestamp (seconds with decimal)
	UpdateID  int64      `json:"update_id"`  // optional: incremental update ID
}

// WhiteBITWsMessage represents a WebSocket message from WhiteBIT
type WhiteBITWsMessage struct {
	ID     json.Number       `json:"id"`     // message ID (can be null or number)
	Method string            `json:"method"` // "depth_update" or "server.ping"
	Params json.RawMessage   `json:"params"` // JSON array with mixed types
	Result string            `json:"result"` // "pong" (for ping response)
	Error  interface{}       `json:"error"`  // error object (null if no error)
}

// whitebitBook represents a single orderbook state (local cache)
type whitebitBook struct {
	bids map[string]float64 // price_string -> quantity
	asks map[string]float64 // price_string -> quantity
}

// WhiteBITSpotParser implements ExchangeParser for WhiteBIT spot markets.
// STATEFUL: Maintains local orderbook and applies incremental delta updates.
type WhiteBITSpotParser struct {
	books map[string]*whitebitBook // symbol -> book state
	mu    sync.Mutex
}

// NewWhiteBITSpotParser creates a new WhiteBIT spot parser with state.
func NewWhiteBITSpotParser() *WhiteBITSpotParser {
	return &WhiteBITSpotParser{
		books: make(map[string]*whitebitBook),
	}
}

// ============================================================================
// WhiteBITSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for WhiteBIT spot.
// Returns newline-delimited JSON (one subscribe message per pair).
func (p *WhiteBITSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for i, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC_USDT"
		msg := map[string]interface{}{
			"id":     i + 1, // use index as message ID
			"method": "depth_subscribe",
			"params": []interface{}{
				symbol,  // market name
				20,      // depth limit
				"0",     // price_interval (no grouping)
				true,    // multiple_sub_flag (allow multiple subscriptions)
			},
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("whitebit spot marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a WhiteBIT WebSocket message into RawOrderbook.
// STATEFUL: Handles both snapshot (params[0]=true) and delta (params[0]=false).
// Snapshot: replaces entire local book for this symbol.
// Delta: applies incremental changes — qty=0 means delete level.
func (p *WhiteBITSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg WhiteBITWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("whitebit spot unmarshal: %w", err)
	}

	// Skip non-depth_update messages (e.g., subscription responses)
	if msg.Method != "depth_update" {
		return nil, nil
	}

	// Parse params as JSON array with mixed types
	// params = [bool, object, string]
	var params []json.RawMessage
	if err := json.Unmarshal(msg.Params, &params); err != nil {
		return nil, fmt.Errorf("whitebit spot params unmarshal: %w", err)
	}

	if len(params) < 2 {
		return nil, fmt.Errorf("whitebit spot: insufficient params (expected >=2, got %d)", len(params))
	}

	// params[0]: boolean (true=snapshot, false=delta)
	var isSnapshot bool
	if err := json.Unmarshal(params[0], &isSnapshot); err != nil {
		return nil, fmt.Errorf("whitebit spot: failed to parse snapshot flag: %w", err)
	}

	// params[1]: orderbook object
	var depthUpdate WhiteBITDepthUpdate
	if err := json.Unmarshal(params[1], &depthUpdate); err != nil {
		return nil, fmt.Errorf("whitebit spot: failed to parse depth update: %w", err)
	}

	// Get symbol from params[2] if available, else derive from pair
	symbol := p.GetPairSymbol(pair)
	if len(params) >= 3 {
		var market string
		if err := json.Unmarshal(params[2], &market); err == nil && market != "" {
			symbol = market
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &whitebitBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
		}
		p.books[symbol] = book
	}

	if isSnapshot {
		// Full snapshot: replace entire book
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
	} else {
		// Delta update: apply changes to existing book
		// qty=0 means remove the level; qty>0 means upsert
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
	}

	// Build RawOrderbook from current book state
	return p.buildRawOrderbook(book, pair, &depthUpdate), nil
}

// buildRawOrderbook converts internal whitebitBook state to a RawOrderbook.
// Sorts bids descending and asks ascending by price.
func (p *WhiteBITSpotParser) buildRawOrderbook(book *whitebitBook, pair string, depth *WhiteBITDepthUpdate) *RawOrderbook {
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
	var tsExchange time.Time
	if depth.Timestamp > 0 {
		tsSeconds := int64(depth.Timestamp)
		tsNanos := int64((depth.Timestamp - float64(tsSeconds)) * 1e9)
		tsExchange = time.Unix(tsSeconds, tsNanos)
	}

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "whitebit",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for WhiteBIT
func (p *WhiteBITSpotParser) GetWSURL() string {
	return "wss://api.whitebit.com/ws"
}

// GetMarketType returns the market type for WhiteBIT spot
func (p *WhiteBITSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to WhiteBIT symbol.
// "BTC/USDT" -> "BTC_USDT" (underscore separator)
func (p *WhiteBITSpotParser) GetPairSymbol(pair string) string {
	// Replace "/" with "_" to match WhiteBIT's naming convention
	return strings.ReplaceAll(pair, "/", "_")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *WhiteBITSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates WhiteBIT symbol → canonical pair map for spot.
// "BTC_USDT" → "BTC/USDT"
func (p *WhiteBITSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// AppPinger interface implementation for WhiteBIT
// ============================================================================

// BuildPingMsg creates a server.ping message for WhiteBIT keepalive.
// Returns: {"id":0,"method":"server.ping","params":[]}
// Implements AppPinger interface.
func (p *WhiteBITSpotParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"id":     0,
		"method": "server.ping",
		"params": []interface{}{},
	}
	b, _ := json.Marshal(msg)
	return b
}

// IsPongMsg checks if the given message is a valid pong response.
// WhiteBIT sends: {"id":0,"result":"pong","error":null}
func (p *WhiteBITSpotParser) IsPongMsg(data []byte) bool {
	var msg WhiteBITWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}
	return msg.Result == "pong"
}

// ============================================================================
// WhiteBITPerpParser — Perpetual Futures (STATEFUL)
//
// WhiteBIT uses the SAME WebSocket endpoint and protocol for both spot and perp.
// The only differences are:
//   - Symbol format: "BTC_PERP" instead of "BTC_USDT"
//   - MarketType: "PERP" instead of "SPOT"
//   - QuoteAsset: always "USDT" (USDT-margined perpetuals)
//
// Same depth_subscribe / depth_update messages, same snapshot/delta format.
// ============================================================================

// WhiteBITPerpParser implements ExchangeParser for WhiteBIT perpetual markets.
// STATEFUL: Maintains local orderbook and applies incremental delta updates.
type WhiteBITPerpParser struct {
	books map[string]*whitebitBook // symbol -> book state
	mu    sync.Mutex
}

// NewWhiteBITPerpParser creates a new WhiteBIT perp parser with state.
func NewWhiteBITPerpParser() *WhiteBITPerpParser {
	return &WhiteBITPerpParser{
		books: make(map[string]*whitebitBook),
	}
}

// BuildSubscribeMsg creates WebSocket subscription messages for WhiteBIT perp.
func (p *WhiteBITPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for i, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC_PERP"
		msg := map[string]interface{}{
			"id":     i + 1,
			"method": "depth_subscribe",
			"params": []interface{}{
				symbol, // market name
				20,     // depth limit
				"0",    // price_interval (no grouping)
				true,   // multiple_sub_flag
			},
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("whitebit perp marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a WhiteBIT perp WebSocket message into RawOrderbook.
// STATEFUL: Handles both snapshot and delta updates.
func (p *WhiteBITPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg WhiteBITWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("whitebit perp unmarshal: %w", err)
	}

	if msg.Method != "depth_update" {
		return nil, nil
	}

	var params []json.RawMessage
	if err := json.Unmarshal(msg.Params, &params); err != nil {
		return nil, fmt.Errorf("whitebit perp params unmarshal: %w", err)
	}

	if len(params) < 2 {
		return nil, fmt.Errorf("whitebit perp: insufficient params (expected >=2, got %d)", len(params))
	}

	var isSnapshot bool
	if err := json.Unmarshal(params[0], &isSnapshot); err != nil {
		return nil, fmt.Errorf("whitebit perp: failed to parse snapshot flag: %w", err)
	}

	var depthUpdate WhiteBITDepthUpdate
	if err := json.Unmarshal(params[1], &depthUpdate); err != nil {
		return nil, fmt.Errorf("whitebit perp: failed to parse depth update: %w", err)
	}

	// Get symbol from params[2] if available
	symbol := p.GetPairSymbol(pair)
	if len(params) >= 3 {
		var market string
		if err := json.Unmarshal(params[2], &market); err == nil && market != "" {
			symbol = market
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Get or create book state
	book, exists := p.books[symbol]
	if !exists {
		book = &whitebitBook{
			bids: make(map[string]float64),
			asks: make(map[string]float64),
		}
		p.books[symbol] = book
	}

	if isSnapshot {
		// Full snapshot: replace entire book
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
	} else {
		// Delta update: qty=0 means remove, qty>0 means upsert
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
	}

	// Build RawOrderbook from current book state
	return p.buildRawOrderbook(book, pair, &depthUpdate), nil
}

// buildRawOrderbook converts internal whitebitBook state to a RawOrderbook for perp.
func (p *WhiteBITPerpParser) buildRawOrderbook(book *whitebitBook, pair string, depth *WhiteBITDepthUpdate) *RawOrderbook {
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
	if depth.Timestamp > 0 {
		tsExchange = time.Unix(int64(depth.Timestamp), int64((depth.Timestamp-float64(int64(depth.Timestamp)))*1e9))
	}

	return &RawOrderbook{
		Exchange:       "whitebit",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     "USDT",
		PushIntervalMs: 0,
	}
}

// GetWSURL returns the WebSocket URL for WhiteBIT (same for spot and perp)
func (p *WhiteBITPerpParser) GetWSURL() string {
	return "wss://api.whitebit.com/ws"
}

// GetMarketType returns the market type for WhiteBIT perpetuals
func (p *WhiteBITPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to WhiteBIT perpetual symbol.
// "BTC/USDT" -> "BTC_PERP"
func (p *WhiteBITPerpParser) GetPairSymbol(pair string) string {
	parts := strings.Split(pair, "/")
	if len(parts) >= 1 {
		return parts[0] + "_PERP"
	}
	return pair
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *WhiteBITPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates WhiteBIT symbol → canonical pair map for perpetuals.
// "BTC_PERP" → "BTC/USDT"
func (p *WhiteBITPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg creates a server.ping message for WhiteBIT keepalive.
// Implements AppPinger interface.
func (p *WhiteBITPerpParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"id":     0,
		"method": "server.ping",
		"params": []interface{}{},
	}
	b, _ := json.Marshal(msg)
	return b
}

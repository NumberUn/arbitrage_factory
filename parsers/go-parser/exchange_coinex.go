package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// =============================================================================
// CoinEx Exchange Parser — STATELESS
//
// WS Endpoints:
//   SPOT:  wss://socket.coinex.com/v2/spot
//   PERP:  wss://socket.coinex.com/v2/futures
//
// Market Types:
//   SPOT:  Spot trading markets
//          Symbol format: "BTCUSDT" (concatenated, no separator)
//          Subscribe: {"id":1,"method":"depth.subscribe","params":{"market_list":[["BTCUSDT",20,"0",true]]}}
//
//   PERP:  Perpetual/Futures markets (derivatives)
//          Symbol format: "BTCUSDT" (same concatenated format)
//          Subscribe: same format as spot
//
// Response (depth.update):
//   {
//     "method": "depth.update",
//     "data": {
//       "market": "BTCUSDT",
//       "is_full": true,
//       "depth": {
//         "asks": [["30740.00", "0.31763545"], ...],
//         "bids": [["30736.00", "0.04857373"], ...],
//         "last": "30746.28",
//         "updated_at": 1689152421692,
//         "checksum": 2578768879
//       }
//     },
//     "id": null
//   }
//
// Ping/Pong:
//   Send: {"method":"server.ping","params":{},"id":1}
//   Expect: {"result":"pong","id":1}
//
// Compression: Uses Deflate (RFC7692), but gorilla/websocket handles it automatically.
// No manual decompression needed.
//
// Stateless: Using full_push_flag=true, each message contains a complete snapshot.
// No local state needed.
// =============================================================================

// CoinExWsMessage wraps incoming WebSocket messages
type CoinExWsMessage struct {
	Method string          `json:"method"`
	Data   json.RawMessage `json:"data"`
	ID     interface{}     `json:"id"`
}

// CoinExDepthData represents the depth data from CoinEx
type CoinExDepthData struct {
	Market    string     `json:"market"`
	IsFull    bool       `json:"is_full"`
	Depth     CoinExBook `json:"depth"`
}

// CoinExBook represents the orderbook data from CoinEx
type CoinExBook struct {
	Asks      [][]string `json:"asks"` // [price, qty]
	Bids      [][]string `json:"bids"` // [price, qty]
	Last      string     `json:"last"`
	UpdatedAt int64      `json:"updated_at"` // unix milliseconds
	Checksum  int64      `json:"checksum"`
}

// CoinExSpotParser implements ExchangeParser for CoinEx spot markets.
// STATELESS: Each message is a complete snapshot (when is_full=true).
type CoinExSpotParser struct{}

// CoinExFuturesParser implements ExchangeParser for CoinEx perpetual markets.
// STATELESS: Each message is a complete snapshot (when is_full=true).
type CoinExFuturesParser struct{}

// ============================================================================
// CoinExSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription message for CoinEx spot.
// Returns single JSON message with all pairs in market_list array.
func (p *CoinExSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	// Convert canonical pairs to CoinEx symbols
	marketList := make([]interface{}, 0, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTCUSDT"
		// [symbol, depth_limit, price_interval, full_push_flag]
		// full_push_flag: true = full snapshots every update, false = incremental diffs
		// We use true for stateless mode (no local book state needed)
		marketList = append(marketList, []interface{}{symbol, 20, "0", true})
	}

	msg := map[string]interface{}{
		"id":     1,
		"method": "depth.subscribe",
		"params": map[string]interface{}{
			"market_list": marketList,
		},
	}

	b, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("coinex spot marshal: %w", err)
	}

	return b, nil
}

// ParseMessage parses a CoinEx spot WebSocket message into RawOrderbook.
// Handles full orderbook snapshots from depth.update channel.
func (p *CoinExSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg CoinExWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("coinex spot unmarshal: %w", err)
	}

	// Skip non-depth.update messages
	if msg.Method != "depth.update" {
		return nil, nil
	}

	var depthData CoinExDepthData
	if err := json.Unmarshal(msg.Data, &depthData); err != nil {
		return nil, fmt.Errorf("coinex spot depth unmarshal: %w", err)
	}

	// Skip if not full snapshot (we only want stateless full snapshots for simplicity)
	if !depthData.IsFull {
		return nil, nil
	}

	return p.parseBook(&depthData, pair)
}

// parseBook converts CoinExDepthData to RawOrderbook for spot.
func (p *CoinExSpotParser) parseBook(depthData *CoinExDepthData, pair string) (*RawOrderbook, error) {
	// Parse bids (sorted desc by price in the exchange data)
	bids := make([]OrderLevel, 0, len(depthData.Depth.Bids))
	for _, level := range depthData.Depth.Bids {
		if len(level) < 2 {
			continue
		}
		price, err := strconv.ParseFloat(level[0], 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(level[1], 64)
		if err != nil {
			continue
		}
		if qty > 0 && price > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sorted asc by price in the exchange data)
	asks := make([]OrderLevel, 0, len(depthData.Depth.Asks))
	for _, level := range depthData.Depth.Asks {
		if len(level) < 2 {
			continue
		}
		price, err := strconv.ParseFloat(level[0], 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(level[1], 64)
		if err != nil {
			continue
		}
		if qty > 0 && price > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Convert unix milliseconds to time.Time
	tsExchange := time.UnixMilli(depthData.Depth.UpdatedAt)

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "coinex",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0, // CoinEx pushes full snapshots; we use real timestamp
	}, nil
}

// GetWSURL returns the WebSocket URL for CoinEx spot
func (p *CoinExSpotParser) GetWSURL() string {
	return "wss://socket.coinex.com/v2/spot"
}

// GetMarketType returns the market type for CoinEx spot
func (p *CoinExSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to CoinEx symbol for spot.
// "BTC/USDT" -> "BTCUSDT"
func (p *CoinExSpotParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *CoinExSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates CoinEx symbol → canonical pair map for spot.
// "BTCUSDT" → "BTC/USDT"
func (p *CoinExSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg constructs a server.ping message for CoinEx
func (p *CoinExSpotParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"method": "server.ping",
		"params": map[string]interface{}{},
		"id":     1,
	}
	b, _ := json.Marshal(msg)
	return b
}

// ============================================================================
// CoinExFuturesParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription message for CoinEx futures.
// Returns single JSON message with all pairs in market_list array.
func (p *CoinExFuturesParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	// Convert canonical pairs to CoinEx symbols
	marketList := make([]interface{}, 0, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTCUSDT"
		// [symbol, depth_limit, price_interval, full_push_flag]
		// full_push_flag: true = full snapshots every update, false = incremental diffs
		// We use true for stateless mode (no local book state needed)
		marketList = append(marketList, []interface{}{symbol, 20, "0", true})
	}

	msg := map[string]interface{}{
		"id":     1,
		"method": "depth.subscribe",
		"params": map[string]interface{}{
			"market_list": marketList,
		},
	}

	b, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("coinex futures marshal: %w", err)
	}

	return b, nil
}

// ParseMessage parses a CoinEx futures WebSocket message into RawOrderbook.
// Handles full orderbook snapshots from depth.update channel.
func (p *CoinExFuturesParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg CoinExWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("coinex futures unmarshal: %w", err)
	}

	// Skip non-depth.update messages
	if msg.Method != "depth.update" {
		return nil, nil
	}

	var depthData CoinExDepthData
	if err := json.Unmarshal(msg.Data, &depthData); err != nil {
		return nil, fmt.Errorf("coinex futures depth unmarshal: %w", err)
	}

	// Skip if not full snapshot (we only want stateless full snapshots for simplicity)
	if !depthData.IsFull {
		return nil, nil
	}

	return p.parseBook(&depthData, pair)
}

// parseBook converts CoinExDepthData to RawOrderbook for futures.
func (p *CoinExFuturesParser) parseBook(depthData *CoinExDepthData, pair string) (*RawOrderbook, error) {
	// Parse bids (sorted desc by price in the exchange data)
	bids := make([]OrderLevel, 0, len(depthData.Depth.Bids))
	for _, level := range depthData.Depth.Bids {
		if len(level) < 2 {
			continue
		}
		price, err := strconv.ParseFloat(level[0], 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(level[1], 64)
		if err != nil {
			continue
		}
		if qty > 0 && price > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sorted asc by price in the exchange data)
	asks := make([]OrderLevel, 0, len(depthData.Depth.Asks))
	for _, level := range depthData.Depth.Asks {
		if len(level) < 2 {
			continue
		}
		price, err := strconv.ParseFloat(level[0], 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(level[1], 64)
		if err != nil {
			continue
		}
		if qty > 0 && price > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Convert unix milliseconds to time.Time
	tsExchange := time.UnixMilli(depthData.Depth.UpdatedAt)

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "coinex",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0, // CoinEx pushes full snapshots; we use real timestamp
	}, nil
}

// GetWSURL returns the WebSocket URL for CoinEx futures
func (p *CoinExFuturesParser) GetWSURL() string {
	return "wss://socket.coinex.com/v2/futures"
}

// GetMarketType returns the market type for CoinEx futures
func (p *CoinExFuturesParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to CoinEx symbol for futures.
// "BTC/USDT" -> "BTCUSDT"
func (p *CoinExFuturesParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *CoinExFuturesParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates CoinEx symbol → canonical pair map for futures.
// "BTCUSDT" → "BTC/USDT"
func (p *CoinExFuturesParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg constructs a server.ping message for CoinEx
func (p *CoinExFuturesParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"method": "server.ping",
		"params": map[string]interface{}{},
		"id":     1,
	}
	b, _ := json.Marshal(msg)
	return b
}

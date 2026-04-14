package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// =============================================================================
// BingX Exchange Parser — STATELESS
//
// WS Endpoints:
//   Spot: wss://open-api-ws.bingx.com/market
//   Perpetual: wss://open-api-swap.bingx.com/swap-market
//
// Symbol Format:
//   Both spot and perpetual use hyphen-separated format (e.g., "BTC-USDT")
//   Canonical: "BTC/USDT" → exchange symbol: "BTC-USDT"
//
// Subscribe Format:
//   Newline-delimited JSON, one message per pair:
//   {"id":"uuid-here","reqType":"sub","dataType":"BTC-USDT@depth"}
//
// Response Format (GZIP compressed):
//   After decompression:
//   {
//     "dataType": "BTC-USDT@depth",
//     "data": {
//       "bids": [["43302.00", "0.000021"], ...],
//       "asks": [["43499.00", "0.000021"], ...],
//       "T": 1571889248276  // Unix milliseconds (ONLY in perpetual)
//     }
//   }
//
// Message Types:
//   1. "@depth" — full orderbook snapshot (stateless)
//   2. "Ping" — plain text heartbeat (handled gracefully, return nil)
//
// CRITICAL: BingX sends GZIP-compressed messages. Must decompress before parsing JSON.
// Spot markets: NO "T" timestamp field (use PushIntervalMs for latency estimation)
// Perpetual markets: HAS "T" timestamp field (unix milliseconds)
//
// Ping/Pong: Server sends plain text "Ping", client responds "Pong" (handled in main loop)
// =============================================================================

// BingXWsMessage represents the decompressed BingX WebSocket message structure
type BingXWsMessage struct {
	DataType string      `json:"dataType"` // e.g., "BTC-USDT@depth"
	Data     json.RawMessage `json:"data"`
}

// BingXDepthData represents the orderbook data from BingX
type BingXDepthData struct {
	Bids [][]string `json:"bids"` // [["price", "qty"], ...]
	Asks [][]string `json:"asks"` // [["price", "qty"], ...]
	T    int64      `json:"T"`    // Timestamp in unix milliseconds (perpetual only)
}

// BingXSpotParser implements ExchangeParser for BingX spot markets.
// STATELESS: Each message is a complete snapshot.
type BingXSpotParser struct{}

// BingXPerpParser implements ExchangeParser for BingX perpetual markets.
// STATELESS: Each message is a complete snapshot.
type BingXPerpParser struct{}

// ============================================================================
// BingXSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for BingX spot.
// Returns newline-delimited JSON (one message per pair).
func (p *BingXSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for i, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC-USDT"
		msg := map[string]interface{}{
			"id":      fmt.Sprintf("sub-%d", i),
			"reqType": "sub",
			"dataType": symbol + "@depth",
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("bingx spot marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a BingX spot WebSocket message into RawOrderbook.
// Handles GZIP-compressed messages and plain text "Ping" heartbeats.
func (p *BingXSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	// Check if this is a plain text "Ping" message
	if string(bytes.TrimSpace(data)) == "Ping" {
		return nil, nil
	}

	// Attempt to decompress GZIP data
	gzReader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		// If gzip fails, it might be plain text "Ping" or invalid data
		if string(bytes.TrimSpace(data)) == "Ping" {
			return nil, nil
		}
		return nil, fmt.Errorf("bingx spot gzip: %w", err)
	}
	defer gzReader.Close()

	decompressed, err := io.ReadAll(gzReader)
	if err != nil {
		return nil, fmt.Errorf("bingx spot decompress: %w", err)
	}

	// Log decompressed message for debugging
	preview := string(decompressed)
	if len(preview) > 300 {
		preview = preview[:300]
	}
	fmt.Printf("BINGX_SPOT_MSG: pair=%s len=%d content=%s\n", pair, len(decompressed), preview)

	// Parse the decompressed JSON
	var msg BingXWsMessage
	if err := json.Unmarshal(decompressed, &msg); err != nil {
		return nil, fmt.Errorf("bingx spot unmarshal: %w", err)
	}

	// Only process @depth messages
	if !strings.Contains(msg.DataType, "@depth") {
		return nil, nil
	}

	var depthData BingXDepthData
	if err := json.Unmarshal(msg.Data, &depthData); err != nil {
		return nil, fmt.Errorf("bingx spot depth unmarshal: %w", err)
	}

	return p.parseDepth(&depthData, pair)
}

// parseDepth converts BingXDepthData to RawOrderbook for spot markets.
func (p *BingXSpotParser) parseDepth(depth *BingXDepthData, pair string) (*RawOrderbook, error) {
	// Parse bids (buy side, sorted desc by price)
	bids := make([]OrderLevel, 0, len(depth.Bids))
	for _, level := range depth.Bids {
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
		if qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sell side, sorted asc by price)
	asks := make([]OrderLevel, 0, len(depth.Asks))
	for _, level := range depth.Asks {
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
		if qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "bingx",
		Pair:           pair,
		TsExchange:     time.Time{}, // Spot has no timestamp in message
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 100, // BingX spot pushes snapshots ~every 100ms
	}, nil
}

// GetWSURL returns the WebSocket URL for BingX spot
func (p *BingXSpotParser) GetWSURL() string {
	return "wss://open-api-ws.bingx.com/market"
}

// GetMarketType returns the market type for BingX spot
func (p *BingXSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to BingX symbol for spot.
// "BTC/USDT" -> "BTC-USDT"
func (p *BingXSpotParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "-")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *BingXSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates BingX symbol → canonical pair map for spot.
// "BTC-USDT" → "BTC/USDT"
func (p *BingXSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// BingXPerpParser implementation
//
// IMPORTANT: BingX swap/perpetual API uses a DIFFERENT format than spot!
// Subscription: "market.depth.BTC-USDT.step0.level20" (not @depth)
// Data format: bids/asks are objects with "p" and "v" fields (not string arrays)
//
// Response format:
// {
//   "code": 0,
//   "dataType": "market.depth.BTC-USDT.step0.level20",
//   "data": {
//     "asks": [{"p": 43500.00, "v": 1.234}, ...],
//     "bids": [{"p": 43499.00, "v": 0.567}, ...],
//     "ts": 1689152421692
//   }
// }
// ============================================================================

// BingXSwapDepthData represents the orderbook data from BingX swap API
type BingXSwapDepthData struct {
	Asks []BingXSwapLevel `json:"asks"` // [{"p": price, "v": volume}, ...]
	Bids []BingXSwapLevel `json:"bids"` // [{"p": price, "v": volume}, ...]
	Ts   int64            `json:"ts"`   // timestamp in unix milliseconds
}

// BingXSwapLevel represents a single price level in BingX swap orderbook
type BingXSwapLevel struct {
	P interface{} `json:"p"` // price (can be float64 or string)
	V interface{} `json:"v"` // volume (can be float64 or string)
}

// BingXSwapWsMessage represents a decompressed BingX swap WebSocket message
type BingXSwapWsMessage struct {
	Code     int             `json:"code"`
	DataType string          `json:"dataType"` // "market.depth.BTC-USDT.step0.level20"
	Data     json.RawMessage `json:"data"`
}

// BuildSubscribeMsg creates WebSocket subscription messages for BingX perpetuals.
// BingX swap uses "{symbol}@depth20" format (NOT "market.depth" which is spot-only).
// Returns newline-delimited JSON (one message per pair).
func (p *BingXPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for i, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC-USDT"
		msg := map[string]interface{}{
			"id":       fmt.Sprintf("sub-%d", i),
			"reqType":  "sub",
			"dataType": fmt.Sprintf("%s@depth20", symbol),
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("bingx perp marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a BingX perpetual WebSocket message into RawOrderbook.
// Handles GZIP-compressed messages and plain text "Ping" heartbeats.
func (p *BingXPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	// Check if this is a plain text "Ping" message
	if string(bytes.TrimSpace(data)) == "Ping" {
		return nil, nil
	}

	// Attempt to decompress GZIP data
	gzReader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		if string(bytes.TrimSpace(data)) == "Ping" {
			return nil, nil
		}
		return nil, fmt.Errorf("bingx perp gzip: %w", err)
	}
	defer gzReader.Close()

	decompressed, err := io.ReadAll(gzReader)
	if err != nil {
		return nil, fmt.Errorf("bingx perp decompress: %w", err)
	}

	// Log decompressed message for debugging
	preview := string(decompressed)
	if len(preview) > 300 {
		preview = preview[:300]
	}
	fmt.Printf("BINGX_PERP_MSG: pair=%s len=%d content=%s\n", pair, len(decompressed), preview)

	// Parse the decompressed JSON (swap format)
	var msg BingXSwapWsMessage
	if err := json.Unmarshal(decompressed, &msg); err != nil {
		// Try to parse as generic message to see what we're dealing with
		var genericMsg map[string]interface{}
		if genericErr := json.Unmarshal(decompressed, &genericMsg); genericErr == nil {
			fmt.Printf("BINGX_PERP_GENERIC: failed to unmarshal as BingXSwapWsMessage, keys=%v\n", getMapKeys(genericMsg))
		} else {
			fmt.Printf("BINGX_PERP_UNMARSHAL: failed to parse as JSON, err=%v\n", err)
		}
		return nil, fmt.Errorf("bingx perp unmarshal: %w", err)
	}

	// Process depth messages: swap API uses "@depth" format
	if strings.Contains(msg.DataType, "@depth") {
		// Swap depth format: bids/asks as [["price","qty"], ...]
		var spotDepth BingXDepthData
		if err := json.Unmarshal(msg.Data, &spotDepth); err == nil {
			return p.parseSpotStyleDepth(&spotDepth, pair)
		}
		// Try swap-specific format as fallback
		var depthData BingXSwapDepthData
		if err := json.Unmarshal(msg.Data, &depthData); err != nil {
			return nil, fmt.Errorf("bingx perp depth unmarshal: %w", err)
		}
		return p.parseSwapDepth(&depthData, pair)
	}

	// Legacy: also handle "market.depth" format if server sends it
	if strings.Contains(msg.DataType, "market.depth.") {
		var depthData BingXSwapDepthData
		if err := json.Unmarshal(msg.Data, &depthData); err != nil {
			return nil, fmt.Errorf("bingx perp depth unmarshal: %w", err)
		}
		return p.parseSwapDepth(&depthData, pair)
	}

	// Not a depth message (subscription ack, error, etc.)
	return nil, nil
}

// parseSwapDepth converts BingXSwapDepthData to RawOrderbook for perpetual markets.
func (p *BingXPerpParser) parseSwapDepth(depth *BingXSwapDepthData, pair string) (*RawOrderbook, error) {
	bids := make([]OrderLevel, 0, len(depth.Bids))
	for _, level := range depth.Bids {
		price := parseSwapFloat(level.P)
		qty := parseSwapFloat(level.V)
		if price > 0 && qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	asks := make([]OrderLevel, 0, len(depth.Asks))
	for _, level := range depth.Asks {
		price := parseSwapFloat(level.P)
		qty := parseSwapFloat(level.V)
		if price > 0 && qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	var tsExchange time.Time
	if depth.Ts > 0 {
		tsExchange = time.UnixMilli(depth.Ts)
	}

	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "bingx",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}, nil
}

// parseSpotStyleDepth handles @depth format data (fallback if BingX sends spot-style for swap)
func (p *BingXPerpParser) parseSpotStyleDepth(depth *BingXDepthData, pair string) (*RawOrderbook, error) {
	bids := make([]OrderLevel, 0, len(depth.Bids))
	for _, level := range depth.Bids {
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
		if qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	asks := make([]OrderLevel, 0, len(depth.Asks))
	for _, level := range depth.Asks {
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
		if qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	var tsExchange time.Time
	if depth.T > 0 {
		tsExchange = time.UnixMilli(depth.T)
	}

	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "bingx",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0,
	}, nil
}

// parseSwapFloat extracts a float64 from an interface{} that can be float64 or string
func parseSwapFloat(v interface{}) float64 {
	switch val := v.(type) {
	case float64:
		return val
	case string:
		f, _ := strconv.ParseFloat(val, 64)
		return f
	case json.Number:
		f, _ := val.Float64()
		return f
	default:
		return 0
	}
}

// getMapKeys extracts keys from a map[string]interface{} for logging
func getMapKeys(m map[string]interface{}) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// GetWSURL returns the WebSocket URL for BingX perpetuals
func (p *BingXPerpParser) GetWSURL() string {
	return "wss://open-api-swap.bingx.com/swap-market"
}

// GetMarketType returns the market type for BingX perpetuals
func (p *BingXPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to BingX symbol for perpetuals.
// "BTC/USDT" -> "BTC-USDT"
func (p *BingXPerpParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "-")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *BingXPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates BingX symbol → canonical pair map for perpetuals.
// "BTC-USDT" → "BTC/USDT"
func (p *BingXPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// =============================================================================
// Arkham Exchange Parser — STATELESS
//
// NOTE: Arkham API spec (arkm.com/docs) is estimated based on standard CLOB
// exchange patterns. The actual API may differ. This parser is designed to be
// defensive and graceful when handling unknown message formats. After live
// testing, adjustments to WS endpoint, message formats, and authentication may
// be needed.
//
// WS Endpoint: wss://arkm.com/ws/v1 (estimated — may need adjustment)
//
// Authentication: Arkham WS requires API key headers in HTTP upgrade:
//   - Arkham-API-Key: API key
//   - Arkham-Signature: Computed signature
// For now, public market data (unauthenticated) is supported. If rejected,
// authentication will be added later.
//
// Market Types:
//   SPOT:  Spot markets
//          Symbol format: "BTC-USDT" (hyphen separator)
//          Subscribe: {"method":"subscribe","channel":"orderbook","symbol":"BTC-USDT","depth":20}
//
//   PERP:  Perpetual/derivatives markets
//          Symbol format: "BTC_USDT_PERP" (underscores with PERP suffix)
//          Subscribe: {"method":"subscribe","channel":"orderbook","symbol":"BTC_USDT_PERP","depth":20}
//
// Response Format (estimated):
//   {
//     "channel": "orderbook",
//     "symbol": "BTC-USDT",
//     "type": "snapshot",  // or "update" / "delta"
//     "data": {
//       "bids": [["42100.50", "1.234"], ...],
//       "asks": [["42101.00", "0.890"], ...],
//       "timestamp": 1704067200123  // unix milliseconds
//     }
//   }
//
// Message Types:
//   - type == "snapshot": Full orderbook snapshot (stateless, use as-is)
//   - type == "update" or "delta": Incremental update (skipped for now)
//   - No explicit subscription ack expected (or ignored if present)
//
// Timestamps: Likely in unix milliseconds. Handles both int64 and string types.
// Ping: Generic JSON ping: {"method":"ping"}
// Quote asset: USDT (standard for Arkham)
// Source: arkm.com (estimated)
// =============================================================================

// ArkhamWsMessage wraps incoming WebSocket messages
type ArkhamWsMessage struct {
	Channel   string          `json:"channel"`
	Symbol    string          `json:"symbol"`
	Type      string          `json:"type"`     // "snapshot", "update", "delta"
	Data      json.RawMessage `json:"data"`
}

// ArkhamWsOrderbook represents the orderbook data from Arkham
type ArkhamWsOrderbook struct {
	Bids      [][]interface{} `json:"bids"`      // [][price, size]
	Asks      [][]interface{} `json:"asks"`      // [][price, size]
	Timestamp interface{}     `json:"timestamp"` // int64 or string (unix ms)
}

// ArkhamSpotParser implements ExchangeParser for Arkham spot markets.
// STATELESS: Each message is a complete snapshot.
type ArkhamSpotParser struct{}

// ArkhamPerpParser implements ExchangeParser for Arkham perpetual markets.
// STATELESS: Each message is a complete snapshot.
type ArkhamPerpParser struct{}

// ============================================================================
// ArkhamSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for Arkham spot.
// Returns newline-delimited JSON (one message per pair).
func (p *ArkhamSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC-USDT"
		msg := map[string]interface{}{
			"method":  "subscribe",
			"channel": "orderbook",
			"symbol":  symbol,
			"depth":   20,
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("arkham spot marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses an Arkham spot WebSocket message into RawOrderbook.
// Handles full orderbook snapshots. Skips delta/update messages.
// Defensive: returns nil for unknown message formats.
func (p *ArkhamSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg ArkhamWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		// Defensive: silently skip unparseable messages
		return nil, nil
	}

	// Skip non-orderbook messages
	if msg.Channel != "orderbook" {
		return nil, nil
	}

	// Skip update/delta messages (only handle snapshots for now)
	if msg.Type == "update" || msg.Type == "delta" {
		return nil, nil
	}

	// Extract orderbook data
	var book ArkhamWsOrderbook
	if err := json.Unmarshal(msg.Data, &book); err != nil {
		// Defensive: silently skip if orderbook structure is unexpected
		return nil, nil
	}

	return p.parseBook(&book, pair)
}

// parseBook converts ArkhamWsOrderbook to RawOrderbook for spot.
func (p *ArkhamSpotParser) parseBook(book *ArkhamWsOrderbook, pair string) (*RawOrderbook, error) {
	// Parse bids (buy side, typically sorted desc by price)
	bids := make([]OrderLevel, 0, len(book.Bids))
	for _, level := range book.Bids {
		if len(level) < 2 {
			continue
		}
		price, qty := parseLevel(level[0], level[1])
		if price > 0 && qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sell side, typically sorted asc by price)
	asks := make([]OrderLevel, 0, len(book.Asks))
	for _, level := range book.Asks {
		if len(level) < 2 {
			continue
		}
		price, qty := parseLevel(level[0], level[1])
		if price > 0 && qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse timestamp (unix milliseconds)
	tsExchange := parseTimestamp(book.Timestamp)

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "arkham",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0, // Arkham includes timestamp in messages; real latency will be used
	}, nil
}

// GetWSURL returns the WebSocket URL for Arkham
func (p *ArkhamSpotParser) GetWSURL() string {
	return "wss://arkm.com/ws/v1"
}

// GetMarketType returns the market type for Arkham spot
func (p *ArkhamSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to Arkham spot symbol.
// "BTC/USDT" -> "BTC-USDT" (hyphen separator)
func (p *ArkhamSpotParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "-")
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *ArkhamSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Arkham symbol → canonical pair map for spot.
// "BTC-USDT" → "BTC/USDT"
func (p *ArkhamSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// ArkhamPerpParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for Arkham perps.
// Returns newline-delimited JSON (one message per pair).
func (p *ArkhamPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC_USDT_PERP"
		msg := map[string]interface{}{
			"method":  "subscribe",
			"channel": "orderbook",
			"symbol":  symbol,
			"depth":   20,
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("arkham perp marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses an Arkham perp WebSocket message into RawOrderbook.
// Handles full orderbook snapshots. Skips delta/update messages.
// Defensive: returns nil for unknown message formats.
func (p *ArkhamPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg ArkhamWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		// Defensive: silently skip unparseable messages
		return nil, nil
	}

	// Skip non-orderbook messages
	if msg.Channel != "orderbook" {
		return nil, nil
	}

	// Skip update/delta messages (only handle snapshots for now)
	if msg.Type == "update" || msg.Type == "delta" {
		return nil, nil
	}

	// Extract orderbook data
	var book ArkhamWsOrderbook
	if err := json.Unmarshal(msg.Data, &book); err != nil {
		// Defensive: silently skip if orderbook structure is unexpected
		return nil, nil
	}

	return p.parseBook(&book, pair)
}

// parseBook converts ArkhamWsOrderbook to RawOrderbook for perps.
func (p *ArkhamPerpParser) parseBook(book *ArkhamWsOrderbook, pair string) (*RawOrderbook, error) {
	// Parse bids (buy side, typically sorted desc by price)
	bids := make([]OrderLevel, 0, len(book.Bids))
	for _, level := range book.Bids {
		if len(level) < 2 {
			continue
		}
		price, qty := parseLevel(level[0], level[1])
		if price > 0 && qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sell side, typically sorted asc by price)
	asks := make([]OrderLevel, 0, len(book.Asks))
	for _, level := range book.Asks {
		if len(level) < 2 {
			continue
		}
		price, qty := parseLevel(level[0], level[1])
		if price > 0 && qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse timestamp (unix milliseconds)
	tsExchange := parseTimestamp(book.Timestamp)

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "arkham",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0, // Arkham includes timestamp in messages; real latency will be used
	}, nil
}

// GetWSURL returns the WebSocket URL for Arkham
func (p *ArkhamPerpParser) GetWSURL() string {
	return "wss://arkm.com/ws/v1"
}

// GetMarketType returns the market type for Arkham perps
func (p *ArkhamPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to Arkham perp symbol.
// "BTC/USDT" -> "BTC_USDT_PERP" (underscores with PERP suffix)
func (p *ArkhamPerpParser) GetPairSymbol(pair string) string {
	base := strings.ReplaceAll(pair, "/", "_")
	return base + "_PERP"
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *ArkhamPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Arkham symbol → canonical pair map for perps.
// "BTC_USDT_PERP" → "BTC/USDT"
func (p *ArkhamPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// Helper functions
// ============================================================================

// parseLevel converts price and qty from interface{} to float64.
// Handles both string and numeric types defensively.
func parseLevel(priceRaw, qtyRaw interface{}) (float64, float64) {
	price := toFloat64(priceRaw)
	qty := toFloat64(qtyRaw)
	return price, qty
}

// toFloat64 converts an interface{} to float64, handling string and numeric types.
func toFloat64(v interface{}) float64 {
	switch val := v.(type) {
	case float64:
		return val
	case float32:
		return float64(val)
	case int:
		return float64(val)
	case int64:
		return float64(val)
	case string:
		f, err := strconv.ParseFloat(val, 64)
		if err != nil {
			return 0
		}
		return f
	default:
		return 0
	}
}

// parseTimestamp converts a timestamp from interface{} to time.Time.
// Handles int64 and string representations of unix milliseconds.
func parseTimestamp(tsRaw interface{}) time.Time {
	var ms int64
	switch val := tsRaw.(type) {
	case float64:
		ms = int64(val)
	case int64:
		ms = val
	case int:
		ms = int64(val)
	case string:
		parsed, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			return time.Now()
		}
		ms = parsed
	default:
		return time.Now()
	}
	return time.UnixMilli(ms)
}

// ============================================================================
// AppPinger implementation for Arkham
// ============================================================================

// ArkhamPinger implements the Pinger interface for Arkham exchanges.
type ArkhamPinger struct{}

// BuildPing returns a ping message for Arkham (generic JSON ping).
func (p *ArkhamPinger) BuildPing() ([]byte, error) {
	msg := map[string]interface{}{
		"method": "ping",
	}
	return json.Marshal(msg)
}

// IsPong checks if a message is a pong response.
// Since Arkham's pong format is unknown, this is a best-guess implementation.
// May need to be adjusted after live testing.
func (p *ArkhamPinger) IsPong(data []byte) bool {
	var msg map[string]interface{}
	if err := json.Unmarshal(data, &msg); err != nil {
		return false
	}

	// Check for common pong patterns
	if method, ok := msg["method"]; ok {
		if methodStr, ok := method.(string); ok {
			return methodStr == "pong"
		}
	}

	// Alternative: check for a "type" field
	if msgType, ok := msg["type"]; ok {
		if typeStr, ok := msgType.(string); ok {
			return typeStr == "pong"
		}
	}

	return false
}

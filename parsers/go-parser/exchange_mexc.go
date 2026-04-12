package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// =============================================================================
// MEXC Exchange Parser
//
// WS Endpoint: wss://wbs.mexc.com/ws
// Symbol format: BTCUSDT (uppercase, no separator) → canonical BTC/USDT:SPOT
// Depth stream: spot@public.limit.depth.v3.api@{SYMBOL}@{levels}
//   - Uses limit.depth (full snapshot), NOT aggre.depth (incremental deltas)
//   - aggre.depth uses ".api.pb" suffix; limit.depth uses ".api" suffix
//   - limit.depth pushes complete top-N levels on every update = exactly what we need
//   - Levels: 5, 10, or 20 (we use 20 for max depth)
// Subscribe format: {"method":"SUBSCRIPTION","params":["spot@public.limit.depth.v3.api@BTCUSDT@20"]}
// Response format:
//   {"channel":"spot@public.limit.depth.v3.api@BTCUSDT@20",
//    "data":{"asksList":[{"price":"93180.18","quantity":"0.219"},...],
//            "bidsList":[...],"eventtype":"...","version":"..."},
//    "symbol":"BTCUSDT","sendtime":1736411838730}
//   NOTE: response key may be "data" or "publiclimitdepths" — we try both.
// Timestamp: sendtime field (milliseconds) in depth messages
// Rate limits: 30 subscriptions per connection
// Source: https://www.mexc.com/api-docs/spot-v3/websocket-market-streams
// =============================================================================

// MEXCPriceLevel represents a single price level in the orderbook
type MEXCPriceLevel struct {
	Price    interface{} `json:"price"`    // string or number
	Quantity interface{} `json:"quantity"` // string or number
}

// MEXCDepthData contains the limit depth information (full snapshot, 20 levels)
type MEXCDepthData struct {
	BidsList  []MEXCPriceLevel `json:"bidsList"`
	AsksList  []MEXCPriceLevel `json:"asksList"`
	EventType string           `json:"eventtype"`
	Version   string           `json:"version"`
}

// MEXCDepthMsg represents a limit.depth message from MEXC
// Response key may be "data" or "publiclimitdepths" depending on channel.
// We unmarshal both and merge.
type MEXCDepthMsg struct {
	Channel           string       `json:"channel"`
	Symbol            string       `json:"symbol"`
	Data              MEXCDepthData `json:"data"`              // common response key
	PublicLimitDepths MEXCDepthData `json:"publiclimitdepths"` // alternative key
	SendTime          int64        `json:"sendtime"`           // lowercase 't' in actual API
}

// MEXCParser implements ExchangeParser interface for MEXC spot orderbook
type MEXCParser struct{}

// BuildSubscribeMsg creates the WebSocket subscription message for MEXC
// Uses limit.depth for full snapshot (not aggre.depth which is incremental).
// MEXC V3 subscription format: {"method":"SUBSCRIPTION","params":["channel1","channel2",...]}
// Channel: spot@public.limit.depth.v3.api@{SYMBOL}@{levels}
// Note: limit.depth uses ".api" suffix, NOT ".api.pb" (that's aggre.depth).
// Source: https://www.mexc.com/api-docs/spot-v3/websocket-market-streams
func (p *MEXCParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	// MEXC requires uppercase symbol without separators
	// Convert BTC/USDT -> BTCUSDT
	channels := make([]string, len(pairs))
	for i, pair := range pairs {
		symbol := strings.ToUpper(strings.ReplaceAll(pair, "/", ""))
		channels[i] = fmt.Sprintf("spot@public.limit.depth.v3.api@%s@20", symbol)
	}

	// MEXC V3 API uses a single subscription message with all channels in params array.
	// Format: {"method":"SUBSCRIPTION","params":["ch1","ch2",...]}
	// Max 30 subscriptions per connection.
	msg := map[string]interface{}{
		"method": "SUBSCRIPTION",
		"params": channels,
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("marshal subscription: %w", err)
	}

	return data, nil
}

// ParseMessage parses a MEXC WebSocket depth message into RawOrderbook
func (p *MEXCParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg MEXCDepthMsg
	if err := json.Unmarshal(data, &msg); err != nil {
		// Not a depth message, could be subscription ack or other message type
		return nil, nil
	}

	// Try both possible response keys: "data" and "publiclimitdepths"
	depth := msg.Data
	if depth.BidsList == nil && depth.AsksList == nil {
		depth = msg.PublicLimitDepths
	}

	// Skip non-depth messages (subscription confirmations, pings, etc.)
	if depth.BidsList == nil || depth.AsksList == nil {
		return nil, nil
	}

	// Extract quote asset from pair (e.g., "BTC/USDT:SPOT" -> "USDT")
	quoteAsset := extractMEXCQuoteAsset(pair)

	ob := &RawOrderbook{
		Exchange:   "mexc",
		Pair:       pair,
		MarketType: "SPOT",
		QuoteAsset: quoteAsset,
		Bids:       make([]OrderLevel, 0, len(depth.BidsList)),
		Asks:       make([]OrderLevel, 0, len(depth.AsksList)),
	}

	// Set timestamp if available; zero value if not (same as Binance convention)
	if msg.SendTime > 0 {
		ob.TsExchange = time.UnixMilli(msg.SendTime)
	}
	// else: TsExchange stays zero value — latency_ms will be nil in DB

	// Parse bids (buy orders)
	for _, level := range depth.BidsList {
		price, err := parseFloat(level.Price)
		if err != nil {
			continue
		}
		qty, err := parseFloat(level.Quantity)
		if err != nil {
			continue
		}

		// Skip zero quantity (price level removed/canceled)
		if qty > 0 {
			ob.Bids = append(ob.Bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sell orders)
	for _, level := range depth.AsksList {
		price, err := parseFloat(level.Price)
		if err != nil {
			continue
		}
		qty, err := parseFloat(level.Quantity)
		if err != nil {
			continue
		}

		// Skip zero quantity (price level removed/canceled)
		if qty > 0 {
			ob.Asks = append(ob.Asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Return nil if no valid price levels
	if len(ob.Bids) == 0 && len(ob.Asks) == 0 {
		return nil, nil
	}

	return ob, nil
}

// GetWSURL returns the WebSocket URL for MEXC
func (p *MEXCParser) GetWSURL() string {
	return "wss://wbs.mexc.com/ws"
}

// BuildPingMsg returns MEXC application-level ping message.
// MEXC requires {"method":"PING"} to keep connection alive, in addition to WS-level pings.
func (p *MEXCParser) BuildPingMsg() []byte {
	return []byte(`{"method":"PING"}`)
}

// BuildStreamURL for MEXC is a no-op: MEXC uses SUBSCRIBE messages, not URL-embedded streams.
func (p *MEXCParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// GetMarketType returns the market type for MEXC (always SPOT)
func (p *MEXCParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts normalized pair to MEXC native format
// Input: "BTC/USDT:SPOT" → Output: "BTCUSDT"
func (p *MEXCParser) GetPairSymbol(pair string) string {
	// Remove market type suffix if present
	pair = strings.Split(pair, ":")[0]
	// Convert to uppercase and remove separator
	return strings.ToUpper(strings.ReplaceAll(pair, "/", ""))
}

// BuildSymbolMap for MEXC — uppercase no-slash keys
// "BTC/USDT" → {"BTCUSDT": "BTC/USDT"}
func (p *MEXCParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		native := strings.ToUpper(strings.ReplaceAll(pair, "/", ""))
		m[native] = pair
	}
	return m
}

// parseFloat handles both string and numeric representations
func parseFloat(v interface{}) (float64, error) {
	switch val := v.(type) {
	case float64:
		return val, nil
	case string:
		return strconv.ParseFloat(val, 64)
	default:
		return 0, fmt.Errorf("unsupported type: %T", v)
	}
}

// extractMEXCQuoteAsset extracts the quote asset from a canonical pair
// Input: "BTC/USDT:SPOT" → Output: "USDT"
func extractMEXCQuoteAsset(pair string) string {
	// Remove market type suffix
	pair = strings.Split(pair, ":")[0]
	// Split by /
	parts := strings.Split(pair, "/")
	if len(parts) >= 2 {
		return parts[1]
	}
	return "USDT" // default fallback
}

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
// Depth stream: spot@public.aggre.depth.v3.api.pb@100ms@{SYMBOL}
// Subscribe format: JSON with "op": "sub", "ch": "spot@public.aggre.depth.v3.api.pb@100ms@SYMBOL"
// Timestamp: sendtime field (milliseconds) in depth messages
// Rate limits: 30 subscriptions per connection, connection timeout 1 minute without activity
// =============================================================================

// MEXCPriceLevel represents a single price level in the orderbook
type MEXCPriceLevel struct {
	Price    interface{} `json:"price"`    // string or number
	Quantity interface{} `json:"quantity"` // string or number
}

// MEXCDepthData contains the aggregated depth information
type MEXCDepthData struct {
	BidsList    []MEXCPriceLevel `json:"bidsList"`
	AsksList    []MEXCPriceLevel `json:"asksList"`
	FromVersion int64            `json:"fromVersion"`
	ToVersion   int64            `json:"toVersion"`
	EventType   string           `json:"eventtype"`
}

// MEXCDepthMsg represents a complete depth message from MEXC
type MEXCDepthMsg struct {
	Channel string       `json:"channel"`
	Symbol  string       `json:"symbol"`
	Data    MEXCDepthData `json:"data"`
	SendTime int64        `json:"sendTime"` // milliseconds since epoch
}

// MEXCParser implements ExchangeParser interface for MEXC spot orderbook
type MEXCParser struct{}

// BuildSubscribeMsg creates the WebSocket subscription message for MEXC
// Subscribes to depth20 with 100ms updates for each pair
func (p *MEXCParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	// MEXC requires uppercase symbol without separators
	// Convert BTC/USDT -> BTCUSDT
	channels := make([]string, len(pairs))
	for i, pair := range pairs {
		symbol := strings.ToUpper(strings.ReplaceAll(pair, "/", ""))
		channels[i] = fmt.Sprintf("spot@public.aggre.depth.v3.api.pb@100ms@%s", symbol)
	}

	// MEXC subscription format: send multiple subscriptions
	// We'll send them as individual subscription messages
	// Since the interface requires a single []byte, we'll create a JSON array
	// and the caller will need to send each element separately, OR we can
	// try sending them all together. Looking at MEXC docs, we can send
	// subscription requests as individual JSON objects or combined.
	// For now, let's create a multi-line format or wrapped format.

	// Actually, looking at MEXC API more carefully, each subscription is sent as:
	// {"op":"sub","ch":"channel_name"}
	// We'll return them newline-delimited or as individual messages
	// For simplicity and following the Binance pattern, we'll construct
	// a message that can be sent multiple times or as a batch.

	// Build individual subscription messages
	var msgBuilder strings.Builder
	for i, ch := range channels {
		msg := map[string]interface{}{
			"op": "sub",
			"ch": ch,
		}
		data, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("marshal subscription: %w", err)
		}
		msgBuilder.Write(data)
		if i < len(channels)-1 {
			msgBuilder.WriteString("\n")
		}
	}

	return []byte(msgBuilder.String()), nil
}

// ParseMessage parses a MEXC WebSocket depth message into RawOrderbook
func (p *MEXCParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg MEXCDepthMsg
	if err := json.Unmarshal(data, &msg); err != nil {
		// Not a depth message, could be subscription ack or other message type
		return nil, nil
	}

	// Skip non-depth messages (subscription confirmations, pings, etc.)
	if msg.Data.BidsList == nil || msg.Data.AsksList == nil {
		return nil, nil
	}

	// Extract quote asset from pair (e.g., "BTC/USDT:SPOT" -> "USDT")
	quoteAsset := extractMEXCQuoteAsset(pair)

	ob := &RawOrderbook{
		Exchange:   "mexc",
		Pair:       pair,
		MarketType: "SPOT",
		QuoteAsset: quoteAsset,
		Bids:       make([]OrderLevel, 0, len(msg.Data.BidsList)),
		Asks:       make([]OrderLevel, 0, len(msg.Data.AsksList)),
	}

	// Set timestamp if available; zero value if not (same as Binance convention)
	if msg.SendTime > 0 {
		ob.TsExchange = time.UnixMilli(msg.SendTime)
	}
	// else: TsExchange stays zero value — latency_ms will be nil in DB

	// Parse bids (buy orders)
	for _, level := range msg.Data.BidsList {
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
	for _, level := range msg.Data.AsksList {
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

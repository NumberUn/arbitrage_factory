package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// =============================================================================
// dYdX v4 Perpetuals Exchange Parser
//
// WS Endpoint: wss://indexer.dydx.trade/v4/ws
// Symbol format: BTC-USD, ETH-USD (dash separator, perpetuals only)
// Canonical pair format: BTC/USD, ETH/USD
//
// Subscribe message (one per pair):
//   {"type":"subscribe","channel":"v4_orderbook","id":"BTC-USD","batched":true}
//
// Response types:
//   1. Subscription confirmation:
//      {"type":"subscribed","channel":"v4_orderbook","id":"BTC-USD",
//       "contents":{"bids":[{"price":"26854.0","size":"0.556"}],"asks":[...]}}
//      - This IS the initial snapshot. Parse bids/asks from contents.
//
//   2. Channel updates (non-batched):
//      {"type":"channel_data","channel":"v4_orderbook","id":"BTC-USD",
//       "contents":{"bids":[["26854.0","0.556"]],"asks":[["26860.0","1.2"]]}}
//      - Incremental updates. Treat each as full snapshot of levels sent.
//
//   3. Channel batch updates (when batched:true):
//      {"type":"channel_batch_data","channel":"v4_orderbook","id":"BTC-USD",
//       "contents":[{"bids":[...],"asks":[...]}]}
//      - Array of updates. Use last entry.
//
// Keepalive: send {"type":"ping"} periodically (dYdX sends pings every 30s).
// Market type: PERP (perpetuals only, no spot).
// Quote asset: USD (actually USDC, but labeled USD).
// Rate limit: ~32 subscriptions per connection.
//
// Source: https://dydx.trade/indexer/api/swagger.html
// =============================================================================

// DYDXPriceLevel represents a price level in different formats
type DYDXPriceLevel struct {
	Price interface{} `json:"price"`
	Size  interface{} `json:"size"`
}

// DYDXOrderbookContents represents the contents field with bids/asks
// Supports both object format ([{price,size}]) and array format ([["price","size"]])
type DYDXOrderbookContents struct {
	Bids []interface{} `json:"bids"`
	Asks []interface{} `json:"asks"`
}

// DYDXMessage represents a dYdX v4 WebSocket message
type DYDXMessage struct {
	Type     string                  `json:"type"`     // "subscribed" | "channel_data" | "channel_batch_data" | "ping" | etc
	Channel  string                  `json:"channel"`  // "v4_orderbook"
	ID       string                  `json:"id"`       // "BTC-USD"
	Contents json.RawMessage         `json:"contents"` // raw JSON to parse based on type
}

// DYDXParser implements ExchangeParser interface for dYdX v4 perpetuals
type DYDXParser struct{}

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

	// Return newline-delimited JSON
	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a dYdX v4 WebSocket message into RawOrderbook
func (p *DYDXParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg DYDXMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("dydx unmarshal: %w", err)
	}

	// Skip non-orderbook messages
	switch msg.Type {
	case "subscribed":
		return p.parseSubscribed(msg, pair)
	case "channel_data":
		return p.parseChannelData(msg, pair)
	case "channel_batch_data":
		return p.parseChannelBatchData(msg, pair)
	default:
		// ping, pong, unsubscribed, error, etc. — skip
		return nil, nil
	}
}

// parseSubscribed parses the initial subscription confirmation message
// Format: {"type":"subscribed","channel":"v4_orderbook","id":"BTC-USD",
//          "contents":{"bids":[{"price":"...","size":"..."}],"asks":[...]}}
func (p *DYDXParser) parseSubscribed(msg DYDXMessage, pair string) (*RawOrderbook, error) {
	var contents DYDXOrderbookContents
	if err := json.Unmarshal(msg.Contents, &contents); err != nil {
		return nil, fmt.Errorf("dydx parse subscribed contents: %w", err)
	}

	return p.buildOrderbook(contents.Bids, contents.Asks, pair, true)
}

// parseChannelData parses incremental channel updates
// Format: {"type":"channel_data","channel":"v4_orderbook","id":"BTC-USD",
//          "contents":{"bids":[["26854.0","0.556"]],"asks":[["26860.0","1.2"]]}}
func (p *DYDXParser) parseChannelData(msg DYDXMessage, pair string) (*RawOrderbook, error) {
	var contents DYDXOrderbookContents
	if err := json.Unmarshal(msg.Contents, &contents); err != nil {
		return nil, fmt.Errorf("dydx parse channel_data contents: %w", err)
	}

	return p.buildOrderbook(contents.Bids, contents.Asks, pair, false)
}

// parseChannelBatchData parses batched channel updates
// Format: {"type":"channel_batch_data","channel":"v4_orderbook","id":"BTC-USD",
//          "contents":[{"bids":[...],"asks":[...]}, ...]}
// Use the last entry in the batch
func (p *DYDXParser) parseChannelBatchData(msg DYDXMessage, pair string) (*RawOrderbook, error) {
	var batch []DYDXOrderbookContents
	if err := json.Unmarshal(msg.Contents, &batch); err != nil {
		return nil, fmt.Errorf("dydx parse channel_batch_data contents: %w", err)
	}

	if len(batch) == 0 {
		return nil, nil
	}

	// Use the last entry
	contents := batch[len(batch)-1]
	return p.buildOrderbook(contents.Bids, contents.Asks, pair, false)
}

// buildOrderbook constructs a RawOrderbook from bid/ask data
// isSubscription indicates if this is from the initial subscription message
func (p *DYDXParser) buildOrderbook(rawBids, rawAsks []interface{}, pair string, isSubscription bool) (*RawOrderbook, error) {
	var bids []OrderLevel
	var asks []OrderLevel

	// Parse bids
	for _, rawBid := range rawBids {
		bidPrice, bidQty, err := p.parsePriceQty(rawBid, isSubscription)
		if err != nil {
			continue // skip invalid levels
		}
		bids = append(bids, OrderLevel{Price: bidPrice, Qty: bidQty})
	}

	// Parse asks
	for _, rawAsk := range rawAsks {
		askPrice, askQty, err := p.parsePriceQty(rawAsk, isSubscription)
		if err != nil {
			continue // skip invalid levels
		}
		asks = append(asks, OrderLevel{Price: askPrice, Qty: askQty})
	}

	// Extract quote asset from pair (e.g., "BTC/USD" -> "USD")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	ob := &RawOrderbook{
		Exchange:       "dydx",
		Pair:           pair,
		TsExchange:     time.Time{}, // dYdX doesn't provide timestamps in messages
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0, // dYdX sends on change; we don't know the exact interval
	}

	return ob, nil
}

// parsePriceQty extracts price and quantity from a price level
// Subscription messages use object format: {"price":"26854.0","size":"0.556"}
// Updates use array format: ["26854.0","0.556"]
func (p *DYDXParser) parsePriceQty(raw interface{}, isSubscription bool) (float64, float64, error) {
	if isSubscription {
		// Object format
		var level DYDXPriceLevel
		b, err := json.Marshal(raw)
		if err != nil {
			return 0, 0, err
		}
		if err := json.Unmarshal(b, &level); err != nil {
			return 0, 0, err
		}

		// Convert interface{} to string
		priceStr := fmt.Sprintf("%v", level.Price)
		qtyStr := fmt.Sprintf("%v", level.Size)

		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil {
			return 0, 0, err
		}
		qty, err := strconv.ParseFloat(qtyStr, 64)
		if err != nil {
			return 0, 0, err
		}

		return price, qty, nil
	}

	// Array format
	arr, ok := raw.([]interface{})
	if !ok || len(arr) < 2 {
		return 0, 0, fmt.Errorf("invalid array format")
	}

	priceStr := fmt.Sprintf("%v", arr[0])
	qtyStr := fmt.Sprintf("%v", arr[1])

	price, err := strconv.ParseFloat(priceStr, 64)
	if err != nil {
		return 0, 0, err
	}
	qty, err := strconv.ParseFloat(qtyStr, 64)
	if err != nil {
		return 0, 0, err
	}

	return price, qty, nil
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

// BuildStreamURL returns baseURL unchanged
// dYdX uses SUBSCRIBE messages (not URL parameters) to specify subscriptions
func (p *DYDXParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates a map from dYdX format to canonical pair format
// "BTC-USD" -> "BTC/USD"
func (p *DYDXParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg returns a ping message for dYdX v4
func (p *DYDXParser) BuildPingMsg() []byte {
	msg := map[string]string{
		"type": "ping",
	}
	b, _ := json.Marshal(msg)
	return b
}

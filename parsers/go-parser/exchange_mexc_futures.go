package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

/*
MEXCFuturesParser implements the ExchangeParser and AppPinger interfaces for MEXC Futures (perpetual) markets.

API SPECIFICATION:
- WebSocket Endpoint: wss://contract.mexc.com/edge
- Symbol Format: BTC_USDT (underscore separator, uppercase)
  Canonical pair format: BTC/USDT
- Subscription Message (per-symbol):
  {"method":"sub.depth","param":{"symbol":"BTC_USDT"}}
- Response Format (depth update):
  {
    "channel":"push.depth",
    "data":{
      "asks":[[6859.5, 3251, 1]],
      "bids":[[6859.0, 1000, 5]],
      "version":96801927
    },
    "symbol":"BTC_USDT",
    "ts":1587442022003
  }
- Order Level Format: [price, order_count, quantity]
  We extract: price (index 0) and quantity (index 2)
- Keepalive: Send {"method":"ping"} every 15 seconds
  Server responds with {"pong":"..."}
- Depth Update Frequency: ~200ms incremental updates

IMPLEMENTATION NOTES:
- Market Type: PERP (perpetual futures)
- Timestamp: Milliseconds from server (ts field)
- Order data: Numeric floats, not strings
- Subscription: Per-symbol (not batch) - each pair requires separate subscription message
*/

type MEXCFuturesParser struct{}

// GetWSURL returns the WebSocket endpoint for MEXC Futures.
func (p *MEXCFuturesParser) GetWSURL() string {
	return "wss://contract.mexc.com/edge"
}

// GetMarketType returns the market type identifier for MEXC Futures.
func (p *MEXCFuturesParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts a canonical pair (BTC/USDT) to MEXC futures symbol format (BTC_USDT).
func (p *MEXCFuturesParser) GetPairSymbol(pair string) string {
	// Convert BTC/USDT to BTC_USDT
	return strings.ToUpper(strings.ReplaceAll(pair, "/", "_"))
}

// BuildSymbolMap creates a mapping from MEXC symbols to canonical pairs.
// Example: {"BTC_USDT": "BTC/USDT"}
func (p *MEXCFuturesParser) BuildSymbolMap(pairs []string) map[string]string {
	symbolMap := make(map[string]string)
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		symbolMap[symbol] = pair
	}
	return symbolMap
}

// BuildStreamURL returns the baseURL unchanged.
// MEXC Futures uses subscription messages rather than URL-based streaming.
func (p *MEXCFuturesParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSubscribeMsg constructs newline-delimited subscription messages for multiple pairs.
// Each pair gets its own message: {"method":"sub.depth","param":{"symbol":"BTC_USDT"}}
// The caller (main.go) splits on newlines and sends each message separately.
func (p *MEXCFuturesParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		msg := map[string]interface{}{
			"method": "sub.depth",
			"param": map[string]string{
				"symbol": symbol,
			},
		}
		data, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal subscription message for pair %s: %w", pair, err)
		}
		messages = append(messages, string(data))
	}
	// Join with newlines so caller can split and send individually
	return []byte(strings.Join(messages, "\n")), nil
}

// BuildPingMsg constructs the MEXC Futures keepalive ping message.
func (p *MEXCFuturesParser) BuildPingMsg() []byte {
	return []byte(`{"method":"ping"}`)
}

// mexcFuturesDepthMessage represents the structure of a depth update from MEXC Futures.
type mexcFuturesDepthMessage struct {
	Channel string `json:"channel"`
	Data    struct {
		Asks    [][]interface{} `json:"asks"`
		Bids    [][]interface{} `json:"bids"`
		Version int64           `json:"version"`
	} `json:"data"`
	Symbol string `json:"symbol"`
	Ts     int64  `json:"ts"`
}

// ParseMessage parses a MEXC Futures depth update message into a RawOrderbook.
// Expected format:
//
//	{
//	  "channel":"push.depth",
//	  "data":{"asks":[[price, orderCount, qty], ...], "bids":[[price, orderCount, qty], ...]},
//	  "symbol":"BTC_USDT",
//	  "ts":1587442022003
//	}
//
// Each level is [price, order_count, quantity] where we use index 0 (price) and 2 (quantity).
func (p *MEXCFuturesParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg mexcFuturesDepthMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal MEXC Futures depth message: %w", err)
	}

	// Only process push.depth messages
	if msg.Channel != "push.depth" {
		return nil, fmt.Errorf("unexpected channel type: %s", msg.Channel)
	}

	// Parse bids (buy orders)
	bids := make([]OrderLevel, 0, len(msg.Data.Bids))
	for _, level := range msg.Data.Bids {
		if len(level) < 3 {
			continue // Skip malformed levels
		}
		price, err := parseFloat(level[0])
		if err != nil {
			continue
		}
		qty, err := parseFloat(level[2])
		if err != nil {
			continue
		}
		if price > 0 && qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sell orders)
	asks := make([]OrderLevel, 0, len(msg.Data.Asks))
	for _, level := range msg.Data.Asks {
		if len(level) < 3 {
			continue // Skip malformed levels
		}
		price, err := parseFloat(level[0])
		if err != nil {
			continue
		}
		qty, err := parseFloat(level[2])
		if err != nil {
			continue
		}
		if price > 0 && qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Convert milliseconds to time.Time
	tsExchange := time.UnixMilli(msg.Ts)

	return &RawOrderbook{
		Exchange:       "mexc",
		Pair:           pair,
		MarketType:     "PERP",
		QuoteAsset:     "", // Not provided by API; can be derived from pair if needed
		Bids:           bids,
		Asks:           asks,
		TsExchange:     tsExchange,
		PushIntervalMs: 0, // Real timestamp provided; not interval-based
	}, nil
}

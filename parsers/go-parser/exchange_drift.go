package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// =============================================================================
// Drift Protocol Exchange Parser — STATELESS (Solana DEX perpetuals only)
//
// WS Endpoint: wss://dlob.drift.trade/ws
//
// Market Type:
//   PERP: Perpetual markets (Solana-based DEX)
//         Symbol format: "SOL-PERP", "BTC-PERP", "ETH-PERP"
//         Canonical pair: "SOL/USD" → exchange symbol: "SOL-PERP"
//
// Subscribe: After connecting, send:
//   {"type":"subscribe","marketType":"perp","channel":"orderbook","market":"SOL-PERP"}
//
// Message Format — Full orderbook snapshot:
//   {
//     "channel": "orderbook",
//     "marketType": "perp",
//     "market": "SOL-PERP",
//     "data": {
//       "bids": [[43500.12, 1.5], [43499.50, 2.3], ...],
//       "asks": [[43500.50, 1.2], [43501.00, 3.1], ...],
//       "slot": 123456789,
//       "oracle": 43500.12,
//       "ts": 1654600034123
//     }
//   }
//
// Notes:
//   - bids/asks are [float64, float64] arrays (price, size)
//   - Drift sends full orderbook snapshots on each update (STATELESS is fine)
//   - "slot" is Solana slot number (useful for sequencing)
//   - "oracle" is the oracle price
//   - "ts" is unix milliseconds
//
// Ping: Send {"type":"ping"}, receive {"type":"pong"}
//
// Quote asset: USD (Drift uses USDC but canonical pairs are X/USD)
// Source: https://dlob.drift.trade/
// =============================================================================

// DriftWsMessage wraps incoming WebSocket messages from Drift
type DriftWsMessage struct {
	Type       string         `json:"type"`       // "orderbook", "pong", etc.
	Channel    string         `json:"channel"`    // "orderbook"
	MarketType string         `json:"marketType"` // "perp"
	Market     string         `json:"market"`     // "SOL-PERP"
	Data       DriftBookData  `json:"data,omitempty"`
}

// DriftBookData represents the orderbook data from Drift
type DriftBookData struct {
	Bids   [][]float64 `json:"bids"`   // [[price, size], ...]
	Asks   [][]float64 `json:"asks"`   // [[price, size], ...]
	Slot   int64       `json:"slot"`   // Solana slot number
	Oracle float64     `json:"oracle"` // Oracle price
	Ts     int64       `json:"ts"`     // Unix milliseconds
}

// DriftPerpParser implements ExchangeParser for Drift Protocol perpetuals.
// STATELESS: Each message is a full orderbook snapshot.
// No internal state maintained — no mutex needed.
type DriftPerpParser struct {
	// Empty struct — no state needed for stateless parser
}

// NewDriftPerpParser creates a new Drift perpetuals parser.
func NewDriftPerpParser() *DriftPerpParser {
	return &DriftPerpParser{}
}

// ============================================================================
// DriftPerpParser implementation
// ============================================================================

// BuildSubscribeMsg creates subscription messages for Drift markets.
// Drift requires individual subscribe messages per market.
// Format: {"type":"subscribe","marketType":"perp","channel":"orderbook","market":"SOL-PERP"}
func (p *DriftPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	// For Drift, we need to send individual subscribe messages for each market.
	// However, since WebSocket handler may send them as separate frames,
	// we'll combine them with newlines for clarity (though each is valid JSON).
	var messages [][]byte

	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair) // e.g., "SOL/USD" -> "SOL-PERP"
		subscribeMsg := map[string]interface{}{
			"type":       "subscribe",
			"marketType": "perp",
			"channel":    "orderbook",
			"market":     symbol,
		}

		msgBytes, err := json.Marshal(subscribeMsg)
		if err != nil {
			return nil, fmt.Errorf("drift subscribe marshal: %w", err)
		}
		messages = append(messages, msgBytes)
	}

	// Combine all messages with newline delimiter
	// The WebSocket handler will send them as separate frames
	if len(messages) == 0 {
		return []byte{}, nil
	}

	var result []byte
	for i, msg := range messages {
		if i > 0 {
			result = append(result, '\n')
		}
		result = append(result, msg...)
	}

	return result, nil
}

// ParseMessage parses a Drift WebSocket message into RawOrderbook.
// Drift sends full orderbook snapshots, so each message is stateless.
// Returns nil if message is not an orderbook update (e.g., pong, subscription acks).
func (p *DriftPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg DriftWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("drift unmarshal: %w", err)
	}

	// Only process orderbook updates — match on channel, type can vary
	if msg.Channel != "orderbook" {
		return nil, nil
	}

	// Validate market type
	if msg.MarketType != "perp" {
		return nil, nil
	}

	bookData := msg.Data

	// Build bids slice and sort by price descending
	bids := make([]OrderLevel, 0, len(bookData.Bids))
	for _, level := range bookData.Bids {
		if len(level) < 2 {
			continue
		}
		price := level[0]
		qty := level[1]
		if qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}
	sort.Slice(bids, func(i, j int) bool {
		return bids[i].Price > bids[j].Price // descending
	})

	// Build asks slice and sort by price ascending
	asks := make([]OrderLevel, 0, len(bookData.Asks))
	for _, level := range bookData.Asks {
		if len(level) < 2 {
			continue
		}
		price := level[0]
		qty := level[1]
		if qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}
	sort.Slice(asks, func(i, j int) bool {
		return asks[i].Price < asks[j].Price // ascending
	})

	// Extract quote asset from pair (e.g., "SOL/USD" -> "USD")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	} else {
		quoteAsset = "USD"
	}

	// Convert unix milliseconds to time.Time
	tsExchange := time.UnixMilli(bookData.Ts)

	return &RawOrderbook{
		Exchange:       "drift",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 0, // Drift provides real timestamps, so we can use real latency
	}, nil
}

// GetWSURL returns the WebSocket URL for Drift
func (p *DriftPerpParser) GetWSURL() string {
	return "wss://dlob.drift.trade/ws"
}

// GetMarketType returns the market type for Drift perpetuals
func (p *DriftPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to Drift perpetual symbol.
// "SOL/USD" -> "SOL-PERP"
// "BTC/USD" -> "BTC-PERP"
// "ETH/USD" -> "ETH-PERP"
func (p *DriftPerpParser) GetPairSymbol(pair string) string {
	parts := strings.Split(pair, "/")
	if len(parts) >= 1 {
		return parts[0] + "-PERP"
	}
	return pair + "-PERP"
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *DriftPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Drift symbol → canonical pair map for perpetuals.
// "SOL-PERP" → "SOL/USD", "BTC-PERP" → "BTC/USD"
func (p *DriftPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// BuildPingMsg builds a ping message for Drift.
// Implements AppPinger interface.
func (p *DriftPerpParser) BuildPingMsg() []byte {
	msg := map[string]interface{}{
		"type": "ping",
	}
	b, _ := json.Marshal(msg)
	return b
}

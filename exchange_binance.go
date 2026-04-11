package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// =============================================================================
// Binance WebSocket Parser — reference implementation
// Other exchanges follow the same interface
// =============================================================================

// BinanceDepthMsg — Binance partial book depth stream message
// Stream: <symbol>@depth20@100ms — top 20 levels, 100ms updates
type BinanceDepthMsg struct {
	LastUpdateID int64      `json:"lastUpdateId"`
	Bids         [][]string `json:"bids"` // [[price, qty], ...]
	Asks         [][]string `json:"asks"`
}

// BinanceParser implements exchange-specific message parsing
type BinanceParser struct{}

// BuildSubscribeMsg creates the WebSocket subscription message for Binance
func (p *BinanceParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	// Binance uses lowercase symbol without slash: BTC/USDT -> btcusdt
	streams := make([]string, len(pairs))
	for i, pair := range pairs {
		symbol := strings.ToLower(strings.ReplaceAll(pair, "/", ""))
		streams[i] = fmt.Sprintf("%s@depth20@100ms", symbol)
	}

	msg := map[string]interface{}{
		"method": "SUBSCRIBE",
		"params": streams,
		"id":     1,
	}

	return json.Marshal(msg)
}

// ParseMessage parses a Binance WebSocket depth message into RawOrderbook
func (p *BinanceParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg BinanceDepthMsg
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("binance unmarshal: %w", err)
	}

	// Skip subscription confirmations and other non-depth messages
	if msg.LastUpdateID == 0 && len(msg.Bids) == 0 {
		return nil, nil // not an error, just not a depth message
	}

	ob := &RawOrderbook{
		Exchange:   "binance",
		Pair:       pair,
		TsExchange: time.Now(), // Binance depth stream doesn't include timestamp
		Bids:       make([]OrderLevel, 0, len(msg.Bids)),
		Asks:       make([]OrderLevel, 0, len(msg.Asks)),
	}

	for _, bid := range msg.Bids {
		if len(bid) < 2 {
			continue
		}
		price, err := strconv.ParseFloat(bid[0], 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(bid[1], 64)
		if err != nil {
			continue
		}
		ob.Bids = append(ob.Bids, OrderLevel{Price: price, Qty: qty})
	}

	for _, ask := range msg.Asks {
		if len(ask) < 2 {
			continue
		}
		price, err := strconv.ParseFloat(ask[0], 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(ask[1], 64)
		if err != nil {
			continue
		}
		ob.Asks = append(ob.Asks, OrderLevel{Price: price, Qty: qty})
	}

	return ob, nil
}

// GetWSURL returns the WebSocket URL for Binance
func (p *BinanceParser) GetWSURL() string {
	return "wss://stream.binance.com:9443/ws"
}

// GetPairSymbol converts normalized pair to exchange format
func (p *BinanceParser) GetPairSymbol(pair string) string {
	return strings.ToLower(strings.ReplaceAll(pair, "/", ""))
}

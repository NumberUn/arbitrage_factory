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
//
// SPOT @depth20@100ms payload:
//   {"lastUpdateId":123,"bids":[...],"asks":[...]}
//   NO timestamp fields — spot partial book streams have no E or T fields.
//   Latency is estimated via inter-arrival timing (see latency.go).
//
// FUTURES @depth20@100ms payload wraps in combined stream and includes:
//   {"e":"depthUpdate","E":1571889248277,"T":1571889248276,"s":"BTCUSDT",
//    "U":390497796,"u":390497878,"b":[...],"a":[...]}
//   T = transaction time (ms), E = event time (ms) — use T for latency.
// BinanceDepthMsg handles BOTH spot and futures partial book depth.
//
// Spot payload:    {"lastUpdateId":N, "bids":[[p,q],...], "asks":[[p,q],...]}
// Futures payload: {"e":"depthUpdate","E":ms,"T":ms,"s":"BTCUSDT",
//                   "U":N,"u":N,"pu":N, "b":[[p,q],...], "a":[[p,q],...]}
//
// Note: Spot uses "bids"/"asks", Futures uses "b"/"a" for the same data!
type BinanceDepthMsg struct {
	// Spot fields
	LastUpdateID int64      `json:"lastUpdateId"`
	Bids         [][]string `json:"bids"` // spot
	Asks         [][]string `json:"asks"` // spot

	// Futures fields
	EventType  string     `json:"e"` // "depthUpdate"
	EventTime  int64      `json:"E"` // event time ms
	TxTime     int64      `json:"T"` // transaction time ms
	Symbol     string     `json:"s"`
	FutBids    [][]string `json:"b"` // futures bids
	FutAsks    [][]string `json:"a"` // futures asks
}

// BinanceParser implements exchange-specific message parsing for spot markets
type BinanceParser struct{}

// BinanceFuturesParser implements exchange-specific message parsing for perpetual futures
type BinanceFuturesParser struct{}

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
	return parseBinanceDepthMessage(data, pair, "SPOT")
}

// ParseMessage for futures market
func (pf *BinanceFuturesParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	return parseBinanceDepthMessage(data, pair, "PERP")
}

// parseBinanceDepthMessage is the common depth parsing logic for both spot and futures
func parseBinanceDepthMessage(data []byte, pair string, marketType string) (*RawOrderbook, error) {
	var msg BinanceDepthMsg
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("binance unmarshal: %w", err)
	}

	// Merge spot/futures field names: futures uses "b"/"a" instead of "bids"/"asks"
	bids := msg.Bids
	asks := msg.Asks
	if len(bids) == 0 && len(msg.FutBids) > 0 {
		bids = msg.FutBids
	}
	if len(asks) == 0 && len(msg.FutAsks) > 0 {
		asks = msg.FutAsks
	}

	// Skip subscription confirmations and other non-depth messages
	if msg.LastUpdateID == 0 && msg.EventType == "" && len(bids) == 0 && len(asks) == 0 {
		return nil, nil // not an error, just not a depth message
	}

	// Extract quote asset from pair (e.g., "BTC/USDT" -> "USDT")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	// Timestamp strategy:
	//   Futures: T field (transaction time ms) is present → real latency available
	//   Spot:    no timestamp in @depth20 stream → TsExchange stays zero,
	//            latency will be estimated via inter-arrival interval in CalcEffectiveTOB
	var tsExchange time.Time
	if msg.TxTime > 0 {
		tsExchange = time.UnixMilli(msg.TxTime) // futures: use transaction time
	} else if msg.EventTime > 0 {
		tsExchange = time.UnixMilli(msg.EventTime) // fallback: event time
	}
	// else: zero value → caller uses interval-based latency estimation

	// PushIntervalMs: only needed for spot where TsExchange will be zero.
	// Futures messages carry T/E timestamps so interval estimation isn't used.
	pushIntervalMs := 0
	if tsExchange.IsZero() {
		pushIntervalMs = 100 // Binance Spot @depth20@100ms
	}

	ob := &RawOrderbook{
		Exchange:       "binance",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           make([]OrderLevel, 0, len(bids)),
		Asks:           make([]OrderLevel, 0, len(asks)),
		MarketType:     marketType,
		QuoteAsset:     quoteAsset,
		PushIntervalMs: pushIntervalMs,
	}

	for _, bid := range bids {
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

	for _, ask := range asks {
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

// GetWSURL returns the WebSocket URL for Binance Spot
func (p *BinanceParser) GetWSURL() string {
	return "wss://stream.binance.com:9443/ws"
}

// GetMarketType returns the market type for Binance Spot
func (p *BinanceParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts normalized pair to exchange format
func (p *BinanceParser) GetPairSymbol(pair string) string {
	return strings.ToLower(strings.ReplaceAll(pair, "/", ""))
}

// BuildStreamURL constructs the Binance combined-stream URL.
// Instead of connecting to /ws and sending a SUBSCRIBE message (which delivers
// raw depth data with no symbol field), we use the /stream?streams=... endpoint
// which wraps every message in {"stream":"<name>","data":{...}}.  This lets
// parseDepthMessage route messages to the correct pair via extractPairFromStream.
//
// Input base URL:  wss://stream.binance.com:9443/ws
// Output example:  wss://stream.binance.com:9443/stream?streams=btcusdt@depth20@100ms/ethusdt@depth20@100ms
func (p *BinanceParser) BuildStreamURL(baseURL string, pairs []string) string {
	return binanceBuildStreamURL(baseURL, pairs)
}

// GetWSURL returns the WebSocket URL for Binance Futures
func (pf *BinanceFuturesParser) GetWSURL() string {
	return "wss://fstream.binance.com/ws"
}

// GetMarketType returns the market type for Binance Futures
func (pf *BinanceFuturesParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts normalized pair to exchange format
func (pf *BinanceFuturesParser) GetPairSymbol(pair string) string {
	return strings.ToLower(strings.ReplaceAll(pair, "/", ""))
}

// BuildStreamURL for futures — uses @depth20@100ms (same as spot; 100ms is valid for futures).
// Binance futures partial book depth supports: @depth20, @depth20@100ms, @depth20@250ms, @depth20@500ms.
// Without suffix = 250ms default. We use @100ms for lowest latency.
// Source: https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Partial-Book-Depth-Streams
func (pf *BinanceFuturesParser) BuildStreamURL(baseURL string, pairs []string) string {
	return binanceBuildStreamURL(baseURL, pairs)
}

// BuildSubscribeMsg for futures (same format as spot).
// NOTE: this message is never sent when BuildStreamURL is used, but the method
// must exist to satisfy the ExchangeParser interface.
func (pf *BinanceFuturesParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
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

// BuildSymbolMap for Binance spot — lowercase no-slash keys (stream format)
// "BTC/USDT" → {"btcusdt": "BTC/USDT"}
func (p *BinanceParser) BuildSymbolMap(pairs []string) map[string]string {
	return binanceBuildSymbolMap(pairs)
}

// BuildSymbolMap for Binance futures — same format as spot
func (pf *BinanceFuturesParser) BuildSymbolMap(pairs []string) map[string]string {
	return binanceBuildSymbolMap(pairs)
}

func binanceBuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		native := strings.ToLower(strings.ReplaceAll(pair, "/", ""))
		m[native] = pair
	}
	return m
}

// binanceBuildStreamURL is the shared implementation for spot and futures.
// It replaces the /ws path with /stream and appends a ?streams= query string
// containing all depth stream names joined by "/".
func binanceBuildStreamURL(baseURL string, pairs []string) string {
	streams := make([]string, len(pairs))
	for i, pair := range pairs {
		symbol := strings.ToLower(strings.ReplaceAll(pair, "/", ""))
		streams[i] = fmt.Sprintf("%s@depth20@100ms", symbol)
	}
	// Replace trailing /ws with /stream; handle both with and without port.
	base := strings.TrimSuffix(baseURL, "/ws")
	return fmt.Sprintf("%s/stream?streams=%s", base, strings.Join(streams, "/"))
}

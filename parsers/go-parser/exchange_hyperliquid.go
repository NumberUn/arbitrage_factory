package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Hyperliquid Exchange Parser — STATELESS
//
// WS Endpoint: wss://api.hyperliquid.xyz/ws
//
// Market Types:
//   PERP:  Perpetual markets (derivatives)
//          Symbol format: "BTC", "ETH" (base asset name only)
//          Subscribe: {"method": "subscribe", "subscription": {"type": "l2Book", "coin": "BTC"}}
//
//   SPOT:  Spot markets
//          Symbol format: "@{index}" (e.g., "@1" for HYPE/USDC)
//          Special case: "PURR/USDC" uses coin="PURR/USDC", not indexed
//          Subscribe: {"method": "subscribe", "subscription": {"type": "l2Book", "coin": "@1"}}
//
// Response (WsBook):
//   {
//     "channel": "l2Book",
//     "data": {
//       "coin": "BTC",
//       "levels": [
//         [{"px": "64500.0", "sz": "1.234", "n": 5}, ...],   // bids (desc price)
//         [{"px": "64510.0", "sz": "0.567", "n": 3}, ...]    // asks (asc price)
//       ],
//       "time": 1764867600518   // unix milliseconds
//     }
//   }
//
// Message Types:
//   1. "subscriptionResponse" — subscription ack, ignore
//   2. "l2Book" — orderbook update (full snapshot, not delta)
//
// Updates: Full snapshots pushed ~every 0.5 seconds per Hyperliquid block.
// NO deltas: Each message contains the complete current book.
// Market type: PERP or SPOT (separate parsers for each)
// Quote asset: USDC (standard settlement)
// Source: https://hyperliquid.gitbook.io/hyperliquid-docs/
// =============================================================================

// HLWsMessage wraps incoming WebSocket messages
type HLWsMessage struct {
	Channel string          `json:"channel"`
	Data    json.RawMessage `json:"data"`
}

// HLWsBook represents the orderbook data from Hyperliquid
type HLWsBook struct {
	Coin   string      `json:"coin"`
	Levels [2][]HLLevel `json:"levels"` // levels[0] = bids, levels[1] = asks
	Time   int64       `json:"time"`    // unix milliseconds
}

// HLLevel represents a single price level in the orderbook
type HLLevel struct {
	Px string `json:"px"` // price (string)
	Sz string `json:"sz"` // size (string)
	N  int    `json:"n"`  // number of orders
}

// HyperliquidPerpParser implements ExchangeParser for Hyperliquid perpetuals.
// STATELESS: Each message is a complete snapshot, no local state needed.
type HyperliquidPerpParser struct{}

// HyperliquidSpotParser implements ExchangeParser for Hyperliquid spot markets.
// Maintains a spotIndexMap: canonical pair (e.g. "HYPE/USDC") → index from spotMeta.
type HyperliquidSpotParser struct {
	spotIndexMap map[string]int // canonical pair → index
}

// NewHyperliquidSpotParser creates a new Hyperliquid spot parser with index mapping.
func NewHyperliquidSpotParser(spotIndexMap map[string]int) *HyperliquidSpotParser {
	return &HyperliquidSpotParser{
		spotIndexMap: spotIndexMap,
	}
}

// NewHyperliquidSpotParserWithFetch creates a spot parser by fetching spotMeta from the Hyperliquid API.
// Falls back to empty map on error (pairs will use name as-is).
func NewHyperliquidSpotParserWithFetch(restURL string, logger *zap.Logger) *HyperliquidSpotParser {
	indexMap := make(map[string]int)

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Post(restURL+"/info", "application/json", strings.NewReader(`{"type":"spotMeta"}`))
	if err != nil {
		if logger != nil {
			logger.Warn("failed to fetch Hyperliquid spotMeta", zap.Error(err))
		}
		return &HyperliquidSpotParser{spotIndexMap: indexMap}
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		if logger != nil {
			logger.Warn("failed to read Hyperliquid spotMeta response", zap.Error(err))
		}
		return &HyperliquidSpotParser{spotIndexMap: indexMap}
	}

	var spotMeta struct {
		Universe []struct {
			Name  string `json:"name"`  // "PURR/USDC"
			Index int    `json:"index"` // 0, 1, 2...
		} `json:"universe"`
	}
	if err := json.Unmarshal(body, &spotMeta); err != nil {
		if logger != nil {
			logger.Warn("failed to parse Hyperliquid spotMeta", zap.Error(err))
		}
		return &HyperliquidSpotParser{spotIndexMap: indexMap}
	}

	for _, pair := range spotMeta.Universe {
		indexMap[pair.Name] = pair.Index
	}

	if logger != nil {
		logger.Info("Hyperliquid spot index map built", zap.Int("pairs", len(indexMap)))
	}

	return &HyperliquidSpotParser{spotIndexMap: indexMap}
}

// ============================================================================
// HyperliquidPerpParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for Hyperliquid perpetuals.
// Returns newline-delimited JSON (one message per pair).
func (p *HyperliquidPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		coin := p.GetPairSymbol(pair) // e.g., "BTC/USDC" -> "BTC"
		msg := map[string]interface{}{
			"method": "subscribe",
			"subscription": map[string]interface{}{
				"type": "l2Book",
				"coin": coin,
			},
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("hyperliquid perp marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a Hyperliquid perpetuals WebSocket message into RawOrderbook.
// Handles full orderbook snapshots from l2Book channel.
func (p *HyperliquidPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg HLWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("hyperliquid perp unmarshal: %w", err)
	}

	// Skip subscription responses and other non-book messages
	if msg.Channel != "l2Book" {
		return nil, nil
	}

	var book HLWsBook
	if err := json.Unmarshal(msg.Data, &book); err != nil {
		return nil, fmt.Errorf("hyperliquid perp book unmarshal: %w", err)
	}

	return p.parseBook(&book, pair)
}

// parseBook converts HLWsBook to RawOrderbook for perpetuals.
func (p *HyperliquidPerpParser) parseBook(book *HLWsBook, pair string) (*RawOrderbook, error) {
	// levels[0] = bids (sorted desc by price)
	// levels[1] = asks (sorted asc by price)

	bids := make([]OrderLevel, 0, len(book.Levels[0]))
	for _, level := range book.Levels[0] {
		price, err := strconv.ParseFloat(level.Px, 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(level.Sz, 64)
		if err != nil {
			continue
		}
		if qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	asks := make([]OrderLevel, 0, len(book.Levels[1]))
	for _, level := range book.Levels[1] {
		price, err := strconv.ParseFloat(level.Px, 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(level.Sz, 64)
		if err != nil {
			continue
		}
		if qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Convert unix milliseconds to time.Time
	tsExchange := time.UnixMilli(book.Time)

	// Extract quote asset from pair (e.g., "BTC/USDC" -> "USDC")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "hyperliquid",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "PERP",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 500, // Hyperliquid pushes snapshots ~every 0.5s per block
	}, nil
}

// GetWSURL returns the WebSocket URL for Hyperliquid
func (p *HyperliquidPerpParser) GetWSURL() string {
	return "wss://api.hyperliquid.xyz/ws"
}

// GetMarketType returns the market type for Hyperliquid perpetuals
func (p *HyperliquidPerpParser) GetMarketType() string {
	return "PERP"
}

// GetPairSymbol converts canonical pair to Hyperliquid coin symbol for perpetuals.
// "BTC/USDC" -> "BTC", "ETH/USDC" -> "ETH"
func (p *HyperliquidPerpParser) GetPairSymbol(pair string) string {
	parts := strings.Split(pair, "/")
	if len(parts) >= 1 {
		return parts[0]
	}
	return pair
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *HyperliquidPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Hyperliquid symbol → canonical pair map for perpetuals.
// "BTC" → "BTC/USDC", "ETH" → "ETH/USDC"
func (p *HyperliquidPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// HyperliquidSpotParser implementation
// ============================================================================

// BuildSubscribeMsg creates WebSocket subscription messages for Hyperliquid spot.
// Returns newline-delimited JSON (one message per pair).
func (p *HyperliquidSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	var messages []string

	for _, pair := range pairs {
		coin := p.GetPairSymbol(pair) // e.g., "HYPE/USDC" -> "@1" or "PURR/USDC" -> "PURR/USDC"
		msg := map[string]interface{}{
			"method": "subscribe",
			"subscription": map[string]interface{}{
				"type": "l2Book",
				"coin": coin,
			},
		}
		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("hyperliquid spot marshal: %w", err)
		}
		messages = append(messages, string(b))
	}

	return []byte(strings.Join(messages, "\n")), nil
}

// ParseMessage parses a Hyperliquid spot WebSocket message into RawOrderbook.
// Handles full orderbook snapshots from l2Book channel.
func (p *HyperliquidSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	var msg HLWsMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("hyperliquid spot unmarshal: %w", err)
	}

	// Skip subscription responses and other non-book messages
	if msg.Channel != "l2Book" {
		return nil, nil
	}

	var book HLWsBook
	if err := json.Unmarshal(msg.Data, &book); err != nil {
		return nil, fmt.Errorf("hyperliquid spot book unmarshal: %w", err)
	}

	return p.parseBook(&book, pair)
}

// parseBook converts HLWsBook to RawOrderbook for spot.
func (p *HyperliquidSpotParser) parseBook(book *HLWsBook, pair string) (*RawOrderbook, error) {
	// levels[0] = bids (sorted desc by price)
	// levels[1] = asks (sorted asc by price)

	bids := make([]OrderLevel, 0, len(book.Levels[0]))
	for _, level := range book.Levels[0] {
		price, err := strconv.ParseFloat(level.Px, 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(level.Sz, 64)
		if err != nil {
			continue
		}
		if qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	asks := make([]OrderLevel, 0, len(book.Levels[1]))
	for _, level := range book.Levels[1] {
		price, err := strconv.ParseFloat(level.Px, 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(level.Sz, 64)
		if err != nil {
			continue
		}
		if qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Convert unix milliseconds to time.Time
	tsExchange := time.UnixMilli(book.Time)

	// Extract quote asset from pair (e.g., "HYPE/USDC" -> "USDC")
	var quoteAsset string
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		quoteAsset = parts[1]
	}

	return &RawOrderbook{
		Exchange:       "hyperliquid",
		Pair:           pair,
		TsExchange:     tsExchange,
		Bids:           bids,
		Asks:           asks,
		MarketType:     "SPOT",
		QuoteAsset:     quoteAsset,
		PushIntervalMs: 500, // Hyperliquid pushes snapshots ~every 0.5s per block
	}, nil
}

// GetWSURL returns the WebSocket URL for Hyperliquid
func (p *HyperliquidSpotParser) GetWSURL() string {
	return "wss://api.hyperliquid.xyz/ws"
}

// GetMarketType returns the market type for Hyperliquid spot
func (p *HyperliquidSpotParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts canonical pair to Hyperliquid coin symbol for spot.
// "HYPE/USDC" -> "@1" (using spotIndexMap lookup)
// "PURR/USDC" -> "PURR/USDC" (special case: not indexed)
func (p *HyperliquidSpotParser) GetPairSymbol(pair string) string {
	// Special case: PURR uses the pair directly, not indexed
	if strings.HasPrefix(pair, "PURR/") {
		return pair
	}

	// Look up index in spotIndexMap
	if idx, ok := p.spotIndexMap[pair]; ok {
		return fmt.Sprintf("@%d", idx)
	}

	// Fallback: if not found, return pair as-is
	return pair
}

// BuildStreamURL returns baseURL unchanged (uses SUBSCRIBE messages)
func (p *HyperliquidSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// BuildSymbolMap creates Hyperliquid symbol → canonical pair map for spot.
// "@1" → "HYPE/USDC", etc.
func (p *HyperliquidSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

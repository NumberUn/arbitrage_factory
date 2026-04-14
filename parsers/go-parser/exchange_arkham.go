package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// =============================================================================
// Arkham Exchange Parser — HTTP REST POLLING
//
// Architecture: Instead of WebSocket streaming, Arkham uses HTTP REST polling.
// Each pair is polled independently at a fixed interval (1 second by default).
//
// REST Endpoint: https://arkm.com/api/v1
// Orderbook endpoint: GET /orderbook?symbol={SYMBOL}&depth=20
//
// Market Types:
//   SPOT:  Spot markets
//          Symbol format: "BTC-USDT" (hyphen separator)
//          Endpoint: GET /orderbook?symbol=BTC-USDT&depth=20
//
//   PERP:  Perpetual/derivatives markets
//          Symbol format: "BTC_USDT_PERP" (underscores with PERP suffix)
//          Endpoint: GET /orderbook?symbol=BTC_USDT_PERP&depth=20
//
// Response Format (standard CLOB pattern):
//   {
//     "symbol": "BTC-USDT",
//     "bids": [["42100.50", "1.234"], ["42099.00", "0.567"], ...],
//     "asks": [["42101.00", "0.890"], ["42102.00", "1.456"], ...],
//     "timestamp": 1704067200123  // unix milliseconds
//   }
//
// Defensive parsing: Handles multiple response formats (arrays of strings/floats,
// nested objects, etc.) and logs errors at WARN level without crashing.
//
// Authentication: API key REQUIRED via ARKHAM_API_KEY environment variable.
// If set, included as "Arkham-Api-Key: {key}" header.
// Without API key, Cloudflare returns 403.
//
// Source: https://arkm.com (estimated — exact API may differ)
// =============================================================================

// ArkhamHTTPResponse represents the parsed JSON response from Arkham REST API
type ArkhamHTTPResponse struct {
	Symbol    string        `json:"symbol"`
	Bids      []interface{} `json:"bids"`      // Can be [][]string or [][]float64 or [{price,qty}...]
	Asks      []interface{} `json:"asks"`      // Can be [][]string or [][]float64 or [{price,qty}...]
	Timestamp interface{}   `json:"timestamp"` // int64 or string (unix ms)
}

// ArkhamSpotPoller implements HTTPPoller for Arkham spot markets.
// Uses HTTP REST polling instead of WebSocket.
type ArkhamSpotPoller struct {
	baseURL   string
	apiKey    string
	httpClient *http.Client
}

// ArkhamPerpPoller implements HTTPPoller for Arkham perpetual markets.
// Uses HTTP REST polling instead of WebSocket.
type ArkhamPerpPoller struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

// NewArkhamSpotPoller creates a new Arkham spot poller with HTTP client.
func NewArkhamSpotPoller(baseURL string) *ArkhamSpotPoller {
	if baseURL == "" {
		baseURL = "https://arkm.com/api/v1"
	}
	return &ArkhamSpotPoller{
		baseURL: baseURL,
		apiKey:  os.Getenv("ARKHAM_API_KEY"),
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// NewArkhamPerpPoller creates a new Arkham perp poller with HTTP client.
func NewArkhamPerpPoller(baseURL string) *ArkhamPerpPoller {
	if baseURL == "" {
		baseURL = "https://arkm.com/api/v1"
	}
	return &ArkhamPerpPoller{
		baseURL: baseURL,
		apiKey:  os.Getenv("ARKHAM_API_KEY"),
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// ============================================================================
// ArkhamSpotPoller implementation
// ============================================================================

// FetchOrderbook fetches the orderbook for a spot pair via HTTP REST.
func (p *ArkhamSpotPoller) FetchOrderbook(ctx context.Context, pair string) (*RawOrderbook, error) {
	symbol := p.getPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC-USDT"
	url := fmt.Sprintf("%s/orderbook?symbol=%s&depth=20", p.baseURL, symbol)

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	// Set headers
	req.Header.Set("User-Agent", "Arbitrage-Parser/1.0")
	if p.apiKey != "" {
		req.Header.Set("Arkham-Api-Key", p.apiKey)
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		preview := string(body)
		if len(preview) > 200 {
			preview = preview[:200]
		}
		fmt.Printf("ARKHAM_HTTP: %d %s → %s\n", resp.StatusCode, url, preview)
		return nil, fmt.Errorf("http %d: %s", resp.StatusCode, preview)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	var httpResp ArkhamHTTPResponse
	if err := json.Unmarshal(body, &httpResp); err != nil {
		return nil, fmt.Errorf("parse json: %w", err)
	}

	return p.parseHTTPResponse(&httpResp, pair)
}

// GetPollInterval returns the polling interval for Arkham spot.
func (p *ArkhamSpotPoller) GetPollInterval() time.Duration {
	return 1 * time.Second
}

// GetMarketType returns "SPOT" for spot markets.
func (p *ArkhamSpotPoller) GetMarketType() string {
	return "SPOT"
}

// parseHTTPResponse converts ArkhamHTTPResponse to RawOrderbook for spot.
func (p *ArkhamSpotPoller) parseHTTPResponse(httpResp *ArkhamHTTPResponse, pair string) (*RawOrderbook, error) {
	// Parse bids (buy side, typically sorted desc by price)
	bids := make([]OrderLevel, 0, len(httpResp.Bids))
	for _, level := range httpResp.Bids {
		price, qty := parseLevelFromAny(level)
		if price > 0 && qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sell side, typically sorted asc by price)
	asks := make([]OrderLevel, 0, len(httpResp.Asks))
	for _, level := range httpResp.Asks {
		price, qty := parseLevelFromAny(level)
		if price > 0 && qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse timestamp (unix milliseconds)
	tsExchange := parseTimestamp(httpResp.Timestamp)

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

// getPairSymbol converts canonical pair to Arkham spot symbol.
// "BTC/USDT" -> "BTC-USDT" (hyphen separator)
func (p *ArkhamSpotPoller) getPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "-")
}

// ============================================================================
// ArkhamPerpPoller implementation
// ============================================================================

// FetchOrderbook fetches the orderbook for a perp pair via HTTP REST.
func (p *ArkhamPerpPoller) FetchOrderbook(ctx context.Context, pair string) (*RawOrderbook, error) {
	symbol := p.getPairSymbol(pair) // e.g., "BTC/USDT" -> "BTC_USDT_PERP"
	url := fmt.Sprintf("%s/orderbook?symbol=%s&depth=20", p.baseURL, symbol)

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	// Set headers
	req.Header.Set("User-Agent", "Arbitrage-Parser/1.0")
	if p.apiKey != "" {
		req.Header.Set("Arkham-Api-Key", p.apiKey)
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		preview := string(body)
		if len(preview) > 200 {
			preview = preview[:200]
		}
		fmt.Printf("ARKHAM_HTTP: %d %s → %s\n", resp.StatusCode, url, preview)
		return nil, fmt.Errorf("http %d: %s", resp.StatusCode, preview)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	var httpResp ArkhamHTTPResponse
	if err := json.Unmarshal(body, &httpResp); err != nil {
		return nil, fmt.Errorf("parse json: %w", err)
	}

	return p.parseHTTPResponse(&httpResp, pair)
}

// GetPollInterval returns the polling interval for Arkham perp.
func (p *ArkhamPerpPoller) GetPollInterval() time.Duration {
	return 1 * time.Second
}

// GetMarketType returns "PERP" for perpetual markets.
func (p *ArkhamPerpPoller) GetMarketType() string {
	return "PERP"
}

// parseHTTPResponse converts ArkhamHTTPResponse to RawOrderbook for perps.
func (p *ArkhamPerpPoller) parseHTTPResponse(httpResp *ArkhamHTTPResponse, pair string) (*RawOrderbook, error) {
	// Parse bids (buy side, typically sorted desc by price)
	bids := make([]OrderLevel, 0, len(httpResp.Bids))
	for _, level := range httpResp.Bids {
		price, qty := parseLevelFromAny(level)
		if price > 0 && qty > 0 {
			bids = append(bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sell side, typically sorted asc by price)
	asks := make([]OrderLevel, 0, len(httpResp.Asks))
	for _, level := range httpResp.Asks {
		price, qty := parseLevelFromAny(level)
		if price > 0 && qty > 0 {
			asks = append(asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse timestamp (unix milliseconds)
	tsExchange := parseTimestamp(httpResp.Timestamp)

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

// getPairSymbol converts canonical pair to Arkham perp symbol.
// "BTC/USDT" -> "BTC_USDT_PERP" (underscores with PERP suffix)
func (p *ArkhamPerpPoller) getPairSymbol(pair string) string {
	base := strings.ReplaceAll(pair, "/", "_")
	return base + "_PERP"
}

// ============================================================================
// ExchangeParser stub implementation (for compatibility with exchange system)
// ============================================================================

// ArkhamSpotParser implements ExchangeParser for compatibility.
// The actual parsing happens in ArkhamSpotPoller. These methods are stubs
// that return errors/empty values and should not be called when HTTPPoller
// routing is active.
type ArkhamSpotParser struct{}

func (p *ArkhamSpotParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	return nil, fmt.Errorf("arkham uses HTTP polling, not WebSocket")
}

func (p *ArkhamSpotParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	return nil, fmt.Errorf("arkham uses HTTP polling, not WebSocket")
}

func (p *ArkhamSpotParser) GetWSURL() string {
	return ""
}

func (p *ArkhamSpotParser) GetMarketType() string {
	return "SPOT"
}

func (p *ArkhamSpotParser) GetPairSymbol(pair string) string {
	return strings.ReplaceAll(pair, "/", "-")
}

func (p *ArkhamSpotParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

func (p *ArkhamSpotParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ArkhamPerpParser implements ExchangeParser for compatibility.
// The actual parsing happens in ArkhamPerpPoller. These methods are stubs
// that return errors/empty values and should not be called when HTTPPoller
// routing is active.
type ArkhamPerpParser struct{}

func (p *ArkhamPerpParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	return nil, fmt.Errorf("arkham uses HTTP polling, not WebSocket")
}

func (p *ArkhamPerpParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	return nil, fmt.Errorf("arkham uses HTTP polling, not WebSocket")
}

func (p *ArkhamPerpParser) GetWSURL() string {
	return ""
}

func (p *ArkhamPerpParser) GetMarketType() string {
	return "PERP"
}

func (p *ArkhamPerpParser) GetPairSymbol(pair string) string {
	base := strings.ReplaceAll(pair, "/", "_")
	return base + "_PERP"
}

func (p *ArkhamPerpParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

func (p *ArkhamPerpParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		symbol := p.GetPairSymbol(pair)
		m[symbol] = pair
	}
	return m
}

// ============================================================================
// Helper functions (shared with legacy WS code)
// ============================================================================

// parseLevelFromAny converts a price/qty level from any format to (float64, float64).
// Handles: []interface{}{price, qty}, {price, qty} object, or direct interface{} pairs.
func parseLevelFromAny(level interface{}) (float64, float64) {
	// Try array format: [price, qty]
	if arr, ok := level.([]interface{}); ok && len(arr) >= 2 {
		price := toFloat64(arr[0])
		qty := toFloat64(arr[1])
		return price, qty
	}

	// Try object format: {price: "...", qty: "..."} (rare but defensive)
	if obj, ok := level.(map[string]interface{}); ok {
		var price, qty float64
		if p, ok := obj["price"]; ok {
			price = toFloat64(p)
		}
		if q, ok := obj["qty"]; ok {
			qty = toFloat64(q)
		}
		if p, ok := obj["p"]; ok {
			price = toFloat64(p)
		}
		if q, ok := obj["q"]; ok {
			qty = toFloat64(q)
		}
		return price, qty
	}

	return 0, 0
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

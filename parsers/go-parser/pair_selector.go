package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// PairSelector — dynamic pair selection at startup
//
// Fetches all available pairs from exchange REST API, sorts by 24h volume,
// excludes top-N (heavily arbitraged by HFT), and randomly selects max_pairs
// from the remaining tail. Each restart = new random selection, maximizing
// market coverage over time.
//
// Falls back to static pairs list on any REST error.
// =============================================================================

// PairSelector fetches and selects pairs from exchange REST API
type PairSelector struct {
	restURL    string
	parserSlug string // "binance" | "mexc" — determines REST endpoint format
	config     PairSelectionConfig
	logger     *zap.Logger
}

// tickerInfo holds pair name and 24h quote volume for sorting
type tickerInfo struct {
	pair        string  // canonical: "DOGE/USDT"
	quoteVolume float64 // 24h volume in quote asset (USD equivalent)
}

// NewPairSelector creates a new dynamic pair selector
func NewPairSelector(restURL, parserSlug string, config PairSelectionConfig, logger *zap.Logger) *PairSelector {
	return &PairSelector{
		restURL:    restURL,
		parserSlug: parserSlug,
		config:     config,
		logger:     logger.With(zap.String("component", "pair_selector")),
	}
}

// SelectPairs fetches tickers, applies filters, returns canonical pairs.
// On any error, returns (nil, err) — caller should fall back to static pairs.
func (ps *PairSelector) SelectPairs() ([]string, error) {
	tickers, err := ps.fetchTickers()
	if err != nil {
		return nil, fmt.Errorf("fetch tickers: %w", err)
	}

	// Filter by quote asset
	var filtered []tickerInfo
	for _, t := range tickers {
		// Check quote filter
		if ps.config.QuoteFilter != "" {
			parts := strings.Split(t.pair, "/")
			if len(parts) != 2 || parts[1] != ps.config.QuoteFilter {
				continue
			}
		}
		// Check minimum volume
		if ps.config.MinVolumeUSD > 0 && t.quoteVolume < ps.config.MinVolumeUSD {
			continue
		}
		filtered = append(filtered, t)
	}

	if len(filtered) == 0 {
		return nil, fmt.Errorf("no pairs match filters (quote=%s, min_vol=%.0f) from %d tickers",
			ps.config.QuoteFilter, ps.config.MinVolumeUSD, len(tickers))
	}

	// Sort by volume descending
	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i].quoteVolume > filtered[j].quoteVolume
	})

	// Exclude top N
	excludeN := ps.config.ExcludeTopN
	if excludeN >= len(filtered) {
		excludeN = len(filtered) - 1 // keep at least 1
	}
	if excludeN < 0 {
		excludeN = 0
	}
	tail := filtered[excludeN:]

	// Random selection from tail
	maxPairs := ps.config.MaxPairs
	if maxPairs <= 0 || maxPairs >= len(tail) {
		maxPairs = len(tail)
	}

	// Shuffle using crypto-seeded rand
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	rng.Shuffle(len(tail), func(i, j int) {
		tail[i], tail[j] = tail[j], tail[i]
	})

	selected := make([]string, maxPairs)
	for i := 0; i < maxPairs; i++ {
		selected[i] = tail[i].pair
	}

	// Log results
	ps.logger.Info("dynamic pair selection complete",
		zap.String("exchange", ps.parserSlug),
		zap.Int("total_tickers", len(tickers)),
		zap.Int("after_filter", len(filtered)),
		zap.Int("excluded_top", excludeN),
		zap.Int("pool_size", len(tail)),
		zap.Int("selected", len(selected)),
	)
	ps.logger.Debug("selected pairs", zap.Strings("pairs", selected))

	return selected, nil
}

// fetchTickers calls exchange REST API and returns all tickers with volumes
func (ps *PairSelector) fetchTickers() ([]tickerInfo, error) {
	switch ps.parserSlug {
	case "binance":
		return ps.fetchBinanceTickers()
	case "mexc":
		return ps.fetchMEXCTickers()
	case "dydx":
		return ps.fetchDYDXTickers()
	case "bitmex":
		return ps.fetchBitMEXTickers()
	case "hyperliquid":
		return ps.fetchHyperliquidTickers()
	default:
		return nil, fmt.Errorf("unsupported exchange for dynamic selection: %s", ps.parserSlug)
	}
}

// fetchBinanceTickers fetches from Binance /api/v3/ticker/24hr (spot)
// or /fapi/v1/ticker/24hr (futures, when restURL points to fapi.binance.com)
func (ps *PairSelector) fetchBinanceTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/api/v3/ticker/24hr"
	if strings.Contains(ps.restURL, "fapi.binance.com") {
		endpoint = ps.restURL + "/fapi/v1/ticker/24hr"
	}

	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var tickers []struct {
		Symbol      string `json:"symbol"`
		QuoteVolume string `json:"quoteVolume"`
	}
	if err := json.Unmarshal(body, &tickers); err != nil {
		return nil, fmt.Errorf("unmarshal binance tickers: %w", err)
	}

	result := make([]tickerInfo, 0, len(tickers))
	for _, t := range tickers {
		vol, err := strconv.ParseFloat(t.QuoteVolume, 64)
		if err != nil {
			continue
		}
		pair := ps.symbolToCanonical(t.Symbol)
		if pair == "" {
			continue
		}
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return result, nil
}

// fetchMEXCTickers fetches from MEXC /api/v3/ticker/24hr
func (ps *PairSelector) fetchMEXCTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/api/v3/ticker/24hr"

	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var tickers []struct {
		Symbol      string `json:"symbol"`
		QuoteVolume string `json:"quoteVolume"`
	}
	if err := json.Unmarshal(body, &tickers); err != nil {
		return nil, fmt.Errorf("unmarshal mexc tickers: %w", err)
	}

	result := make([]tickerInfo, 0, len(tickers))
	for _, t := range tickers {
		vol, err := strconv.ParseFloat(t.QuoteVolume, 64)
		if err != nil {
			continue
		}
		pair := ps.symbolToCanonical(t.Symbol)
		if pair == "" {
			continue
		}
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return result, nil
}

// symbolToCanonical converts exchange symbol to canonical pair format
// "DOGEUSDT" → "DOGE/USDT" (if QuoteFilter is "USDT")
// Returns "" if symbol doesn't match the quote filter
func (ps *PairSelector) symbolToCanonical(symbol string) string {
	quote := ps.config.QuoteFilter
	if quote == "" {
		quote = "USDT" // default
	}

	symbol = strings.ToUpper(symbol)
	if !strings.HasSuffix(symbol, quote) {
		return ""
	}

	base := strings.TrimSuffix(symbol, quote)
	if base == "" {
		return ""
	}

	return base + "/" + quote
}

// fetchDYDXTickers fetches from dYdX v4 indexer /v4/perpetualMarkets
func (ps *PairSelector) fetchDYDXTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/v4/perpetualMarkets"

	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Markets map[string]struct {
			Ticker    string `json:"ticker"`
			Volume24H string `json:"volume24H"`
		} `json:"markets"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal dydx markets: %w", err)
	}

	result := make([]tickerInfo, 0, len(resp.Markets))
	for _, m := range resp.Markets {
		vol, err := strconv.ParseFloat(m.Volume24H, 64)
		if err != nil {
			continue
		}
		// dYdX ticker format: "BTC-USD" → canonical "BTC/USD"
		pair := strings.ReplaceAll(m.Ticker, "-", "/")
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return result, nil
}

// fetchBitMEXTickers fetches from BitMEX /api/v1/instrument?columns=symbol,volume24h,state&count=500
func (ps *PairSelector) fetchBitMEXTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/api/v1/instrument?columns=symbol,volume24h,turnover24h,state,typ&count=500&reverse=false"

	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var instruments []struct {
		Symbol      string  `json:"symbol"`
		Volume24h   float64 `json:"volume24h"`
		Turnover24h float64 `json:"turnover24h"`
		State       string  `json:"state"`
		Typ         string  `json:"typ"`
	}
	if err := json.Unmarshal(body, &instruments); err != nil {
		return nil, fmt.Errorf("unmarshal bitmex instruments: %w", err)
	}

	result := make([]tickerInfo, 0, len(instruments))
	for _, inst := range instruments {
		if inst.State != "Open" {
			continue
		}
		// Only perpetual swaps
		if inst.Typ != "FFWCSX" && inst.Typ != "FFCCSX" {
			continue // FFWCSX = perpetual swap (XBT-settled), FFCCSX = USDT-settled
		}

		pair := ps.bitmexSymbolToCanonical(inst.Symbol)
		if pair == "" {
			continue
		}

		// Use turnover24h as USD volume (it's in XBT for inverse, but good enough for ranking)
		vol := inst.Turnover24h
		if vol == 0 {
			vol = inst.Volume24h
		}
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return result, nil
}

// bitmexSymbolToCanonical converts BitMEX symbol to canonical pair
// "XBTUSD" → "BTC/USD", "ETHUSD" → "ETH/USD", "SOLUSD" → "SOL/USD"
func (ps *PairSelector) bitmexSymbolToCanonical(symbol string) string {
	// Replace XBT → BTC
	symbol = strings.Replace(symbol, "XBT", "BTC", 1)

	// Try common quote suffixes
	for _, quote := range []string{"USDT", "USD"} {
		if strings.HasSuffix(symbol, quote) {
			base := strings.TrimSuffix(symbol, quote)
			if base == "" {
				continue
			}
			return base + "/" + quote
		}
	}
	return ""
}

// fetchHyperliquidTickers fetches from Hyperliquid info API
// Perp: POST /info with {"type": "metaAndAssetCtxs"}
// Spot: POST /info with {"type": "spotMetaAndAssetCtxs"}
func (ps *PairSelector) fetchHyperliquidTickers() ([]tickerInfo, error) {
	// Try perp meta first (most common use case)
	perpTickers, perpErr := ps.fetchHyperliquidPerpTickers()
	spotTickers, spotErr := ps.fetchHyperliquidSpotTickers()

	var result []tickerInfo
	if perpErr == nil {
		result = append(result, perpTickers...)
	}
	if spotErr == nil {
		result = append(result, spotTickers...)
	}

	if len(result) == 0 {
		if perpErr != nil {
			return nil, fmt.Errorf("hyperliquid perp: %w", perpErr)
		}
		return nil, fmt.Errorf("hyperliquid spot: %w", spotErr)
	}

	return result, nil
}

// fetchHyperliquidPerpTickers fetches perpetual market metadata and volumes
func (ps *PairSelector) fetchHyperliquidPerpTickers() ([]tickerInfo, error) {
	// POST to /info with {"type": "metaAndAssetCtxs"}
	// Response: [{"universe": [{"name": "BTC", "szDecimals": 5, ...}]}, [{"dayNtlVlm": "123456.78", ...}]]
	body, err := ps.httpPost(ps.restURL+"/info", `{"type":"metaAndAssetCtxs"}`)
	if err != nil {
		return nil, err
	}

	// Response is a JSON array: [meta, assetCtxs]
	var resp []json.RawMessage
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal hyperliquid perp meta: %w", err)
	}
	if len(resp) < 2 {
		return nil, fmt.Errorf("hyperliquid perp meta: expected 2 elements, got %d", len(resp))
	}

	// Parse meta (universe)
	var meta struct {
		Universe []struct {
			Name string `json:"name"` // "BTC", "ETH"
		} `json:"universe"`
	}
	if err := json.Unmarshal(resp[0], &meta); err != nil {
		return nil, fmt.Errorf("unmarshal hyperliquid perp universe: %w", err)
	}

	// Parse asset contexts (volumes)
	var assetCtxs []struct {
		DayNtlVlm string `json:"dayNtlVlm"` // 24h notional volume USD
	}
	if err := json.Unmarshal(resp[1], &assetCtxs); err != nil {
		return nil, fmt.Errorf("unmarshal hyperliquid perp asset ctxs: %w", err)
	}

	result := make([]tickerInfo, 0, len(meta.Universe))
	for i, asset := range meta.Universe {
		if i >= len(assetCtxs) {
			break
		}
		vol, err := strconv.ParseFloat(assetCtxs[i].DayNtlVlm, 64)
		if err != nil {
			continue
		}
		// Hyperliquid perps: "BTC" → "BTC/USDC"
		pair := asset.Name + "/USDC"
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}

	return result, nil
}

// fetchHyperliquidSpotTickers fetches spot market metadata and volumes
func (ps *PairSelector) fetchHyperliquidSpotTickers() ([]tickerInfo, error) {
	// POST to /info with {"type": "spotMetaAndAssetCtxs"}
	body, err := ps.httpPost(ps.restURL+"/info", `{"type":"spotMetaAndAssetCtxs"}`)
	if err != nil {
		return nil, err
	}

	// Response: [{"tokens": [...], "universe": [{"name": "PURR/USDC", "tokens": [1,0], "index": 0}]}, [{...asset ctxs...}]]
	var resp []json.RawMessage
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal hyperliquid spot meta: %w", err)
	}
	if len(resp) < 2 {
		return nil, fmt.Errorf("hyperliquid spot meta: expected 2 elements, got %d", len(resp))
	}

	// Parse spot meta (universe)
	var spotMeta struct {
		Universe []struct {
			Name   string `json:"name"`  // "PURR/USDC", "HYPE/USDC"
			Index  int    `json:"index"` // 0, 1, 2...
		} `json:"universe"`
	}
	if err := json.Unmarshal(resp[0], &spotMeta); err != nil {
		return nil, fmt.Errorf("unmarshal hyperliquid spot universe: %w", err)
	}

	// Parse asset contexts
	var assetCtxs []struct {
		DayNtlVlm string `json:"dayNtlVlm"`
	}
	if err := json.Unmarshal(resp[1], &assetCtxs); err != nil {
		return nil, fmt.Errorf("unmarshal hyperliquid spot asset ctxs: %w", err)
	}

	result := make([]tickerInfo, 0, len(spotMeta.Universe))
	for i, asset := range spotMeta.Universe {
		if i >= len(assetCtxs) {
			break
		}
		vol, err := strconv.ParseFloat(assetCtxs[i].DayNtlVlm, 64)
		if err != nil {
			continue
		}
		// Spot pair names are already canonical: "PURR/USDC", "HYPE/USDC"
		result = append(result, tickerInfo{pair: asset.Name, quoteVolume: vol})
	}

	return result, nil
}

// httpGet performs an HTTP GET with timeout
func (ps *PairSelector) httpGet(url string) ([]byte, error) {
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, fmt.Errorf("http get %s: %w", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http get %s: status %d", url, resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read body %s: %w", url, err)
	}

	return body, nil
}

// httpPost performs an HTTP POST with JSON body and timeout
func (ps *PairSelector) httpPost(url string, jsonBody string) ([]byte, error) {
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Post(url, "application/json", strings.NewReader(jsonBody))
	if err != nil {
		return nil, fmt.Errorf("http post %s: %w", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http post %s: status %d", url, resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read body %s: %w", url, err)
	}

	return body, nil
}

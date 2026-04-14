package main

import (
	"bytes"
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
	marketType string // "spot" | "perp" | "futures" — for exchanges with multiple markets
	config     PairSelectionConfig
	logger     *zap.Logger
}

// tickerInfo holds pair name and 24h quote volume for sorting
type tickerInfo struct {
	pair        string  // canonical: "DOGE/USDT"
	quoteVolume float64 // 24h volume in quote asset (USD equivalent)
}

// NewPairSelector creates a new dynamic pair selector
func NewPairSelector(restURL, parserSlug, marketType string, config PairSelectionConfig, logger *zap.Logger) *PairSelector {
	return &PairSelector{
		restURL:    restURL,
		parserSlug: parserSlug,
		marketType: marketType,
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
	case "deribit":
		return ps.fetchDeribitTickers()
	case "drift":
		return ps.fetchDriftTickers()
	case "coinex":
		if ps.marketType == "perp" || ps.marketType == "futures" {
			return ps.fetchCoinExPerpTickers()
		}
		return ps.fetchCoinExTickers()
	case "whitebit":
		if ps.marketType == "perp" || ps.marketType == "futures" {
			return ps.fetchWhiteBITPerpTickers()
		}
		return ps.fetchWhiteBITTickers()
	case "bingx":
		// BingX uses different endpoints for spot vs perp
		if ps.marketType == "perp" || ps.marketType == "futures" {
			return ps.fetchBingXPerpTickers()
		}
		return ps.fetchBingXTickers()
	case "btse":
		// BTSE uses different endpoints for spot vs perp
		if ps.marketType == "perp" || ps.marketType == "futures" {
			return ps.fetchBTSEPerpTickers()
		}
		return ps.fetchBTSETickers()
	case "ascendex":
		// AscendEX uses different endpoints for spot vs perp
		if ps.marketType == "perp" || ps.marketType == "futures" {
			return ps.fetchAscendEXPerpTickers()
		}
		return ps.fetchAscendEXTickers()
	case "exmo":
		// EXMO spot only (no perpetuals)
		return ps.fetchEXMOTickers()
	case "toobit":
		// Toobit uses different endpoints for spot vs perp
		if ps.marketType == "perp" || ps.marketType == "futures" {
			return ps.fetchToobitPerpTickers()
		}
		return ps.fetchToobitTickers()
	case "pionex":
		// Pionex spot only (no perpetuals)
		return ps.fetchPionexTickers()
	case "arkham":
		return nil, fmt.Errorf("arkham does not support dynamic pair selection yet")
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

// fetchDeribitTickers fetches from Deribit public/get_instruments + ticker
// Deribit requires currency-specific queries for perpetuals.
// We query all major currencies to capture the full market.
func (ps *PairSelector) fetchDeribitTickers() ([]tickerInfo, error) {
	// Expanded list of currencies with active perpetuals on Deribit.
	// "USDC" fetches all LINEAR perpetuals (SOL_USDC-PERPETUAL, XRP_USDC-PERPETUAL, etc.)
	// Individual currencies fetch INVERSE perpetuals (BTC-PERPETUAL, ETH-PERPETUAL)
	currencies := []string{
		"USDC", "BTC", "ETH", "SOL", "XRP", "DOGE", "AVAX", "MATIC", "LINK", "ADA", "DOT",
		"SHIB", "NEAR", "OP", "ARB", "LDO", "APE", "BLUR", "CORE", "STARKNET",
		"SEI", "SUI", "APT", "PRIME", "POPCAT", "USUAL", "MOVE", "RENDER",
		"WIF", "GIGA", "TRUMP", "MICHI", "GRASS", "HIPPO", "EDGY", "ONDO", "BNB",
	}
	var tickers []tickerInfo
	var successCount, failureCount int

	for _, currency := range currencies {
		endpoint := fmt.Sprintf("%s/api/v2/public/get_book_summary_by_currency?currency=%s&kind=future", ps.restURL, currency)
		body, err := ps.httpGet(endpoint)
		if err != nil {
			failureCount++
			ps.logger.Debug("deribit ticker fetch failed for currency", zap.String("currency", currency), zap.Error(err))
			continue
		}

		var resp struct {
			Result []struct {
				InstrumentName string  `json:"instrument_name"`
				Volume         float64 `json:"volume"`
				MarkPrice      float64 `json:"mark_price"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			failureCount++
			ps.logger.Debug("deribit unmarshal failed for currency", zap.String("currency", currency), zap.Error(err))
			continue
		}

		currencyTickerCount := 0
		for _, item := range resp.Result {
			if !strings.HasSuffix(item.InstrumentName, "-PERPETUAL") {
				continue
			}
			nameWithoutPerp := strings.TrimSuffix(item.InstrumentName, "-PERPETUAL")
			var pair string
			if strings.Contains(nameWithoutPerp, "_") {
				// Linear perpetual: "SOL_USDC" → "SOL/USD"
				parts := strings.SplitN(nameWithoutPerp, "_", 2)
				pair = parts[0] + "/USD"
			} else {
				// Inverse perpetual: "BTC" → "BTC/USD"
				pair = nameWithoutPerp + "/USD"
			}
			vol := item.Volume * item.MarkPrice // convert coin volume to USD notional
			tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
			currencyTickerCount++
		}

		if currencyTickerCount > 0 {
			successCount++
			ps.logger.Debug("deribit fetched tickers for currency",
				zap.String("currency", currency),
				zap.Int("count", currencyTickerCount))
		}
	}

	ps.logger.Info("deribit ticker fetch summary",
		zap.Int("currencies_attempted", len(currencies)),
		zap.Int("currencies_succeeded", successCount),
		zap.Int("currencies_failed", failureCount),
		zap.Int("total_tickers_fetched", len(tickers)))

	if len(tickers) == 0 {
		return nil, fmt.Errorf("no deribit perpetual tickers found (tried %d currencies)", len(currencies))
	}
	return tickers, nil
}

// fetchDriftTickers fetches from Drift Protocol REST API.
// Drift Protocol has a REST API at https://mainnet-beta.api.drift.trade/markets
// which returns a list of all perpetual markets with volume data.
// Alternatively, the info endpoint POST https://dlob.drift.trade/info can provide metadata.
func (ps *PairSelector) fetchDriftTickers() ([]tickerInfo, error) {
	// Try the public markets endpoint first
	// This returns all perpetual markets with relevant metadata
	endpoint := ps.restURL + "/markets"

	body, err := ps.httpGet(endpoint)
	if err != nil {
		ps.logger.Warn("drift markets REST failed, trying DLOB fallback", zap.Error(err))
		tickers, dlErr := ps.fetchDriftTickersFromDLOB()
		if dlErr != nil {
			ps.logger.Warn("drift DLOB also failed, using hardcoded fallback pairs", zap.Error(dlErr))
			return ps.driftHardcodedFallback(), nil
		}
		return tickers, nil
	}

	// Drift markets response is an array of market objects
	var markets []struct {
		Symbol           string  `json:"symbol"`            // "SOL-PERP", "BTC-PERP", etc.
		Volume24H        float64 `json:"volume_24h"`        // 24h volume in USD
		Volume24HNotional *float64 `json:"volume_24h_notional"` // alternative volume field
		BaseAssetAmount  float64 `json:"base_asset_amount"` // total liquidity
	}
	if err := json.Unmarshal(body, &markets); err != nil {
		return nil, fmt.Errorf("drift unmarshal markets: %w", err)
	}

	var tickers []tickerInfo
	for _, market := range markets {
		// Extract base asset from symbol: "SOL-PERP" → "SOL"
		if !strings.HasSuffix(market.Symbol, "-PERP") {
			continue
		}
		base := strings.TrimSuffix(market.Symbol, "-PERP")

		// Canonical pair: "SOL" → "SOL/USD"
		pair := base + "/USD"

		// Use volume, preferring notional volume if available
		vol := market.Volume24H
		if market.Volume24HNotional != nil && *market.Volume24HNotional > 0 {
			vol = *market.Volume24HNotional
		}

		if vol > 0 {
			tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
		}
	}

	if len(tickers) == 0 {
		// Fallback: try to use the DLOB info endpoint for metadata
		// This is less reliable but provides an alternative if markets endpoint fails
		ps.logger.Debug("drift markets endpoint returned no tickers, falling back to dlob info")
		dlTickers, dlErr := ps.fetchDriftTickersFromDLOB()
		if dlErr != nil || len(dlTickers) == 0 {
			ps.logger.Warn("drift DLOB also returned no tickers, using hardcoded fallback")
			return ps.driftHardcodedFallback(), nil
		}
		return dlTickers, nil
	}

	ps.logger.Info("drift ticker fetch complete",
		zap.Int("total_markets", len(markets)),
		zap.Int("perpetuals_found", len(tickers)))

	return tickers, nil
}

// fetchDriftTickersFromDLOB fetches from Drift DLOB info endpoint as fallback.
// This uses POST https://dlob.drift.trade/info with type: "metaAndAssetCtxs"
// to retrieve market metadata. Similar pattern to Hyperliquid.
func (ps *PairSelector) fetchDriftTickersFromDLOB() ([]tickerInfo, error) {
	// DLOB info endpoint
	dlObEndpoint := "https://dlob.drift.trade/info"

	// Request metadata and asset contexts
	body, err := ps.httpPost(dlObEndpoint, `{"type":"metaAndAssetCtxs"}`)
	if err != nil {
		ps.logger.Debug("drift dlob info fetch failed", zap.Error(err))
		return nil, fmt.Errorf("drift dlob info: %w", err)
	}

	// Response is typically an object with perp_markets array
	var resp struct {
		PerpMarkets []struct {
			Symbol    string  `json:"symbol"`  // "SOL-PERP"
			Volume24H float64 `json:"volume24H"`
		} `json:"perp_markets"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		ps.logger.Debug("drift dlob info unmarshal failed", zap.Error(err))
		return nil, fmt.Errorf("drift dlob info unmarshal: %w", err)
	}

	var tickers []tickerInfo
	for _, market := range resp.PerpMarkets {
		if !strings.HasSuffix(market.Symbol, "-PERP") {
			continue
		}
		base := strings.TrimSuffix(market.Symbol, "-PERP")
		pair := base + "/USD"
		if market.Volume24H > 0 {
			tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: market.Volume24H})
		}
	}

	if len(tickers) == 0 {
		return nil, fmt.Errorf("drift dlob info returned no perpetual markets")
	}

	return tickers, nil
}

// driftHardcodedFallback returns the top Drift perpetual markets with estimated volumes.
// Used when both REST endpoints (markets + DLOB) are unavailable (503, etc.).
func (ps *PairSelector) driftHardcodedFallback() []tickerInfo {
	return []tickerInfo{
		{pair: "SOL/USD", quoteVolume: 50000000},
		{pair: "BTC/USD", quoteVolume: 30000000},
		{pair: "ETH/USD", quoteVolume: 20000000},
		{pair: "DOGE/USD", quoteVolume: 5000000},
		{pair: "SUI/USD", quoteVolume: 3000000},
		{pair: "WIF/USD", quoteVolume: 2000000},
		{pair: "RNDR/USD", quoteVolume: 1500000},
		{pair: "AVAX/USD", quoteVolume: 1000000},
		{pair: "LINK/USD", quoteVolume: 1000000},
		{pair: "ARB/USD", quoteVolume: 800000},
	}
}

// fetchCoinExTickers fetches from CoinEx /v2/spot/ticker (all markets)
func (ps *PairSelector) fetchCoinExTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/v2/spot/ticker"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Data []struct {
			Market string `json:"market"` // "BTCUSDT"
			Value  string `json:"value"`  // 24h volume in quote
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("coinex unmarshal: %w", err)
	}

	var tickers []tickerInfo
	for _, item := range resp.Data {
		vol, _ := strconv.ParseFloat(item.Value, 64)
		// Convert BTCUSDT → BTC/USDT by finding quote suffix
		pair := coinexSymbolToCanonical(item.Market)
		if pair == "" {
			continue
		}
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return tickers, nil
}

// fetchCoinExPerpTickers fetches from CoinEx /v2/futures/ticker (perpetual markets)
func (ps *PairSelector) fetchCoinExPerpTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/v2/futures/ticker"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Data []struct {
			Market string `json:"market"` // "BTCUSDT"
			Value  string `json:"value"`  // 24h volume in quote (USDT)
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("coinex perp unmarshal: %w", err)
	}

	fmt.Printf("COINEX_TICKER_PERP: data_count=%d\n", len(resp.Data))

	var tickers []tickerInfo
	for _, item := range resp.Data {
		vol, _ := strconv.ParseFloat(item.Value, 64)
		// Convert BTCUSDT → BTC/USDT by finding quote suffix
		pair := coinexSymbolToCanonical(item.Market)
		if pair == "" {
			continue
		}
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return tickers, nil
}

// coinexSymbolToCanonical converts "BTCUSDT" → "BTC/USDT"
func coinexSymbolToCanonical(symbol string) string {
	quotes := []string{"USDT", "USDC", "BTC", "ETH"}
	for _, q := range quotes {
		if strings.HasSuffix(symbol, q) {
			base := strings.TrimSuffix(symbol, q)
			if base != "" {
				return base + "/" + q
			}
		}
	}
	return ""
}

// fetchWhiteBITTickers fetches from WhiteBIT /api/v4/public/ticker
func (ps *PairSelector) fetchWhiteBITTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/api/v4/public/ticker"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	// WhiteBIT returns a map: {"BTC_USDT": {"base_volume": "...", "quote_volume": "..."}, ...}
	var resp map[string]struct {
		QuoteVolume string `json:"quote_volume"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("whitebit unmarshal: %w", err)
	}

	var tickers []tickerInfo
	for symbol, data := range resp {
		vol, _ := strconv.ParseFloat(data.QuoteVolume, 64)
		// BTC_USDT → BTC/USDT
		pair := strings.Replace(symbol, "_", "/", 1)
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return tickers, nil
}

// fetchWhiteBITPerpTickers fetches from WhiteBIT /api/v4/public/ticker
// and filters for _PERP pairs only. Converts BTC_PERP → BTC/USDT (canonical).
func (ps *PairSelector) fetchWhiteBITPerpTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/api/v4/public/ticker"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	// WhiteBIT returns a map: {"BTC_PERP": {"quote_volume": "..."}, "BTC_USDT": {...}, ...}
	var resp map[string]struct {
		QuoteVolume string `json:"quote_volume"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("whitebit perp unmarshal: %w", err)
	}

	var tickers []tickerInfo
	for symbol, data := range resp {
		if !strings.HasSuffix(symbol, "_PERP") {
			continue
		}
		vol, _ := strconv.ParseFloat(data.QuoteVolume, 64)
		// BTC_PERP → BTC/USDT (canonical pair for USDT-margined perpetuals)
		base := strings.TrimSuffix(symbol, "_PERP")
		pair := base + "/USDT"
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return tickers, nil
}

// fetchBingXTickers fetches from BingX spot ticker endpoint
// BingX requires a timestamp query parameter (unix milliseconds).
func (ps *PairSelector) fetchBingXTickers() ([]tickerInfo, error) {
	endpoint := fmt.Sprintf("%s/openApi/spot/v1/ticker/24hr?timestamp=%d", ps.restURL, time.Now().UnixMilli())
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	// Debug: log raw response for troubleshooting dynamic pair selection
	preview := string(body)
	if len(preview) > 500 {
		preview = preview[:500]
	}
	fmt.Printf("BINGX_TICKER_SPOT: endpoint=%s resp_len=%d preview=%s\n", endpoint, len(body), preview)

	// Use json.Decoder with UseNumber to handle quoteVolume as either string or number.
	// BingX API returns quoteVolume as float64, not string.
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()

	var resp struct {
		Code int `json:"code"`
		Data []struct {
			Symbol      string      `json:"symbol"`      // "BTC-USDT"
			QuoteVolume json.Number `json:"quoteVolume"`  // 24h volume in quote (can be string or number)
		} `json:"data"`
	}
	if err := decoder.Decode(&resp); err != nil {
		return nil, fmt.Errorf("bingx unmarshal: %w", err)
	}

	fmt.Printf("BINGX_TICKER_SPOT: code=%d data_count=%d\n", resp.Code, len(resp.Data))
	if len(resp.Data) > 0 {
		fmt.Printf("BINGX_TICKER_SPOT: first_item symbol=%s quoteVolume=%s\n", resp.Data[0].Symbol, resp.Data[0].QuoteVolume.String())
	}

	var tickers []tickerInfo
	for _, item := range resp.Data {
		vol, _ := item.QuoteVolume.Float64()
		// BTC-USDT → BTC/USDT
		pair := strings.Replace(item.Symbol, "-", "/", 1)
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return tickers, nil
}

// fetchBingXPerpTickers fetches from BingX swap (perpetual) ticker endpoint
func (ps *PairSelector) fetchBingXPerpTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/openApi/swap/v2/quote/ticker"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Data []struct {
			Symbol      string `json:"symbol"`      // "BTC-USDT"
			QuoteVolume string `json:"quoteVolume"`  // 24h volume in quote
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("bingx perp unmarshal: %w", err)
	}

	var tickers []tickerInfo
	for _, item := range resp.Data {
		vol, _ := strconv.ParseFloat(item.QuoteVolume, 64)
		// BTC-USDT → BTC/USDT
		pair := strings.Replace(item.Symbol, "-", "/", 1)
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return tickers, nil
}

// fetchAscendEXTickers fetches from AscendEX /api/pro/v1/ticker (spot)
// AscendEX "volume" is BASE volume (e.g. 0.015 BTC), NOT quote volume.
// We multiply by close price to estimate quote volume in USDT.
func (ps *PairSelector) fetchAscendEXTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/api/pro/v1/ticker"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	// AscendEX returns: {"code":0,"data":[{"symbol":"BTC/USDT","volume":"0.015","close":"67000",...}, ...]}
	// Note: "code" is a JSON number (0), NOT a string — use json.Number to handle both
	var resp struct {
		Code json.Number `json:"code"`
		Data []struct {
			Symbol string `json:"symbol"` // "BTC/USDT"
			Volume string `json:"volume"` // 24h volume in BASE asset (e.g. BTC amount)
			Close  string `json:"close"`  // last traded price
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("ascendex spot unmarshal: %w", err)
	}

	fmt.Printf("ASCENDEX_TICKER_SPOT: code=%s data_count=%d\n", resp.Code.String(), len(resp.Data))
	if len(resp.Data) > 0 {
		fmt.Printf("ASCENDEX_TICKER_SPOT: first_item symbol=%s volume=%s close=%s\n",
			resp.Data[0].Symbol, resp.Data[0].Volume, resp.Data[0].Close)
	}

	var tickers []tickerInfo
	for _, item := range resp.Data {
		baseVol, _ := strconv.ParseFloat(item.Volume, 64)
		closePrice, _ := strconv.ParseFloat(item.Close, 64)
		// Estimate quote volume = base volume * close price
		// If close price is 0 or missing, fall back to base volume alone
		quoteVol := baseVol
		if closePrice > 0 {
			quoteVol = baseVol * closePrice
		}
		// AscendEX already uses "/" format, so just use as-is
		pair := item.Symbol
		if pair == "" {
			continue
		}
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: quoteVol})
	}
	return tickers, nil
}

// fetchAscendEXPerpTickers fetches from AscendEX /api/pro/v2/futures/ticker (perpetual)
// Perpetuals use "BTC-PERP" format and must be converted to canonical "BTC/USDT".
// AscendEX perp volume field is "baseVol" (base asset volume) — multiply by close price.
func (ps *PairSelector) fetchAscendEXPerpTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/api/pro/v2/futures/ticker"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	// AscendEX futures: {"code":0,"data":[{"symbol":"BTC-PERP","baseVol":"0.015","close":"67000",...}, ...]}
	// Note: "code" is a JSON number (0), NOT a string — use json.Number
	// Note: futures uses "baseVol" not "volume"
	var resp struct {
		Code json.Number `json:"code"`
		Data []struct {
			Symbol  string `json:"symbol"`  // "BTC-PERP"
			BaseVol string `json:"baseVol"` // 24h volume in base asset
			Volume  string `json:"volume"`  // fallback — try both field names
			Close   string `json:"close"`   // last traded / mark price
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("ascendex perp unmarshal: %w", err)
	}

	fmt.Printf("ASCENDEX_TICKER_PERP: code=%s data_count=%d\n", resp.Code.String(), len(resp.Data))
	if len(resp.Data) > 0 {
		fmt.Printf("ASCENDEX_TICKER_PERP: first_item symbol=%s baseVol=%s volume=%s close=%s\n",
			resp.Data[0].Symbol, resp.Data[0].BaseVol, resp.Data[0].Volume, resp.Data[0].Close)
	}

	var tickers []tickerInfo
	for _, item := range resp.Data {
		// Filter for perpetuals only (symbol ends with -PERP)
		if !strings.HasSuffix(item.Symbol, "-PERP") {
			continue
		}

		// Prefer baseVol, fall back to volume
		volStr := item.BaseVol
		if volStr == "" || volStr == "0" {
			volStr = item.Volume
		}
		baseVol, _ := strconv.ParseFloat(volStr, 64)
		closePrice, _ := strconv.ParseFloat(item.Close, 64)
		// Estimate quote volume = base volume * close price
		quoteVol := baseVol
		if closePrice > 0 {
			quoteVol = baseVol * closePrice
		}
		// Convert "BTC-PERP" → "BTC/USDT" (canonical)
		base := strings.TrimSuffix(item.Symbol, "-PERP")
		pair := base + "/USDT"
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: quoteVol})
	}
	return tickers, nil
}

// fetchEXMOTickers fetches from EXMO /v1.1/ticker (spot pairs only)
// EXMO returns a map of pair → {vol, ...} like {"BTC_USDT":{"vol":"123.45","vol_curr":"5678900.12",...}}
func (ps *PairSelector) fetchEXMOTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/v1.1/ticker"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	// EXMO returns a map: {"BTC_USDT": {"vol": "123.45", "vol_curr": "5678900.12", ...}, ...}
	var resp map[string]struct {
		Vol     string `json:"vol"`      // 24h volume in base asset
		VolCurr string `json:"vol_curr"` // 24h volume in quote asset (what we use)
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("exmo unmarshal: %w", err)
	}

	var tickers []tickerInfo
	for symbol, data := range resp {
		// Use vol_curr (quote volume) for consistency with other exchanges
		vol, _ := strconv.ParseFloat(data.VolCurr, 64)
		// BTC_USDT → BTC/USDT
		pair := strings.Replace(symbol, "_", "/", 1)
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return tickers, nil
}

// fetchToobitTickers fetches from Toobit /quote/v1/ticker/24hr (spot)
// Toobit returns an array of tickers with {s:"BTCUSDT", qv:"12345678.90",...}
func (ps *PairSelector) fetchToobitTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/quote/v1/ticker/24hr"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var tickers []struct {
		Symbol     string `json:"s"`  // "BTCUSDT"
		QuoteVol   string `json:"qv"` // quote volume (24h volume in quote asset)
	}
	if err := json.Unmarshal(body, &tickers); err != nil {
		return nil, fmt.Errorf("toobit spot unmarshal: %w", err)
	}

	result := make([]tickerInfo, 0, len(tickers))
	for _, t := range tickers {
		vol, _ := strconv.ParseFloat(t.QuoteVol, 64)
		// BTCUSDT → BTC/USDT (convert no-separator format to canonical)
		pair := ps.toobitSymbolToCanonical(t.Symbol)
		if pair == "" {
			continue
		}
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return result, nil
}

// fetchToobitPerpTickers fetches from Toobit /quote/v1/ticker/24hr (perpetual)
// Toobit perpetuals use the same ticker endpoint as spot, with {s:"BTCUSDT", qv:"..."}
// Convert BTCUSDT → BTC/USDT (canonical pair for USDT-margined perpetuals)
func (ps *PairSelector) fetchToobitPerpTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/quote/v1/ticker/24hr"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	var tickers []struct {
		Symbol     string `json:"s"`  // "BTCUSDT"
		QuoteVol   string `json:"qv"` // quote volume
	}
	if err := json.Unmarshal(body, &tickers); err != nil {
		return nil, fmt.Errorf("toobit perp unmarshal: %w", err)
	}

	result := make([]tickerInfo, 0, len(tickers))
	for _, t := range tickers {
		vol, _ := strconv.ParseFloat(t.QuoteVol, 64)
		// BTCUSDT → BTC/USDT
		pair := ps.toobitSymbolToCanonical(t.Symbol)
		if pair == "" {
			continue
		}
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return result, nil
}

// toobitSymbolToCanonical converts Toobit symbol "BTCUSDT" → canonical "BTC/USDT"
func (ps *PairSelector) toobitSymbolToCanonical(symbol string) string {
	symbol = strings.ToUpper(symbol)

	// Try common quote suffixes
	for _, quote := range []string{"USDT", "USDC", "BTC", "ETH", "USD"} {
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

// fetchBTSETickers fetches from BTSE spot /spot/api/v3.2/market_summary
func (ps *PairSelector) fetchBTSETickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/spot/api/v3.2/market_summary"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	// BTSE returns volume as number (not string) — use json.Number to handle both
	var tickers []struct {
		Symbol string      `json:"symbol"` // "BTC-USDT"
		Volume json.Number `json:"volume"` // 24h volume in quote asset (number or string)
	}
	if err := json.Unmarshal(body, &tickers); err != nil {
		return nil, fmt.Errorf("btse spot unmarshal: %w", err)
	}

	result := make([]tickerInfo, 0, len(tickers))
	for _, t := range tickers {
		vol, _ := t.Volume.Float64()
		// BTC-USDT → BTC/USDT
		pair := strings.Replace(t.Symbol, "-", "/", 1)
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return result, nil
}

// fetchBTSEPerpTickers fetches from BTSE futures market summary.
// BTSE futures API versions vary. We try multiple paths.
// Also try: use spot market_summary and filter for perpetual symbols (PFC suffix).
func (ps *PairSelector) fetchBTSEPerpTickers() ([]tickerInfo, error) {
	// Try multiple BTSE futures endpoints in order of likelihood
	endpoints := []string{
		ps.restURL + "/futures/api/v2.2/market_summary",
		ps.restURL + "/futures/api/v2.1/market_summary",
		ps.restURL + "/futures/api/market_summary",
		ps.restURL + "/futures/api/v3.2/market_summary",
	}

	var body []byte
	var err error
	for _, endpoint := range endpoints {
		body, err = ps.httpGet(endpoint)
		if err == nil {
			ps.logger.Info("btse perp ticker endpoint found", zap.String("endpoint", endpoint))
			break
		}
		ps.logger.Debug("btse perp endpoint failed", zap.String("endpoint", endpoint), zap.Error(err))
	}
	if err != nil {
		// Last resort: fetch from spot endpoint and filter for perpetual symbols
		ps.logger.Warn("btse perp: all futures endpoints failed, trying spot endpoint for PFC symbols")
		return ps.fetchBTSEPerpFromSpot()
	}

	// BTSE returns volume as number — use json.Number
	var tickers []struct {
		Symbol string      `json:"symbol"` // "BTC-USD_0" or "BTCPFC"
		Volume json.Number `json:"volume"`
	}
	if err := json.Unmarshal(body, &tickers); err != nil {
		return nil, fmt.Errorf("btse perp unmarshal: %w", err)
	}

	result := make([]tickerInfo, 0, len(tickers))
	for _, t := range tickers {
		vol, _ := t.Volume.Float64()
		// BTSE futures symbols: "BTCPFC" (perpetual) or "BTC-USD_0"
		// Strip common suffixes and convert
		symbol := t.Symbol
		symbol = strings.TrimSuffix(symbol, "PFC") // BTCPFC → BTC
		symbol = strings.TrimSuffix(symbol, "_0")   // BTC-USD_0 → BTC-USD
		pair := strings.Replace(symbol, "-", "/", 1)
		// If symbol had no separator (like "BTC" from "BTCPFC"), add /USD
		if !strings.Contains(pair, "/") {
			pair = pair + "/USD"
		}
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return result, nil
}

// fetchBTSEPerpFromSpot uses the spot market_summary endpoint and filters
// for perpetual symbols (suffix "PFC" = Perpetual Futures Contract).
// This is a fallback when all futures-specific endpoints return 404.
func (ps *PairSelector) fetchBTSEPerpFromSpot() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/spot/api/v3.2/market_summary"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, fmt.Errorf("btse spot fallback for perp: %w", err)
	}

	var tickers []struct {
		Symbol string      `json:"symbol"`
		Volume json.Number `json:"volume"`
	}
	if err := json.Unmarshal(body, &tickers); err != nil {
		return nil, fmt.Errorf("btse spot unmarshal for perp: %w", err)
	}

	var result []tickerInfo
	for _, t := range tickers {
		// Filter for perpetual symbols: "BTCPFC", "ETHPFC", etc.
		if !strings.HasSuffix(t.Symbol, "PFC") {
			continue
		}
		vol, _ := t.Volume.Float64()
		base := strings.TrimSuffix(t.Symbol, "PFC")
		pair := base + "/USD"
		result = append(result, tickerInfo{pair: pair, quoteVolume: vol})
	}

	if len(result) == 0 {
		return nil, fmt.Errorf("btse spot: no PFC (perpetual) symbols found")
	}

	ps.logger.Info("btse perp: found perpetual symbols via spot endpoint",
		zap.Int("count", len(result)))
	return result, nil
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

// fetchPionexTickers fetches from Pionex /api/v1/market/tickers
// Pionex returns tickers in a data array with symbol names in underscore format (BTC_USDT).
func (ps *PairSelector) fetchPionexTickers() ([]tickerInfo, error) {
	endpoint := ps.restURL + "/api/v1/market/tickers"
	body, err := ps.httpGet(endpoint)
	if err != nil {
		return nil, err
	}

	// Pionex returns: {"data": {"tickers": [{"symbol": "BTC_USDT", "amount": "12345678.90", ...}, ...]}}
	var resp struct {
		Data struct {
			Tickers []struct {
				Symbol string `json:"symbol"` // "BTC_USDT"
				Amount string `json:"amount"` // 24h quote volume as string
			} `json:"tickers"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("pionex unmarshal: %w", err)
	}

	var tickers []tickerInfo
	for _, t := range resp.Data.Tickers {
		vol, _ := strconv.ParseFloat(t.Amount, 64)
		// BTC_USDT → BTC/USDT
		pair := strings.Replace(t.Symbol, "_", "/", 1)
		tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
	}
	return tickers, nil
}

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
	case "coinex":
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
// Deribit requires currency-specific queries, so we query BTC, ETH, SOL
func (ps *PairSelector) fetchDeribitTickers() ([]tickerInfo, error) {
	currencies := []string{"BTC", "ETH", "SOL", "XRP", "DOGE", "AVAX", "MATIC", "LINK", "ADA", "DOT"}
	var tickers []tickerInfo

	for _, currency := range currencies {
		endpoint := fmt.Sprintf("%s/api/v2/public/get_book_summary_by_currency?currency=%s&kind=future", ps.restURL, currency)
		body, err := ps.httpGet(endpoint)
		if err != nil {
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
			continue
		}

		for _, item := range resp.Result {
			if !strings.HasSuffix(item.InstrumentName, "-PERPETUAL") {
				continue
			}
			base := strings.TrimSuffix(item.InstrumentName, "-PERPETUAL")
			pair := base + "/USD"
			vol := item.Volume * item.MarkPrice // convert coin volume to USD notional
			tickers = append(tickers, tickerInfo{pair: pair, quoteVolume: vol})
		}
	}

	if len(tickers) == 0 {
		return nil, fmt.Errorf("no deribit perpetual tickers found")
	}
	return tickers, nil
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

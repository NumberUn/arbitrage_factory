package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
)

// =============================================================================
// Toobit client — implements Exchange + PriceFeed interfaces
//
// Auth: HMAC-SHA256 via X-BB-APIKEY header + timestamp + signature query params
// Signature = hex(HMAC_SHA256(secret, queryString + requestBody + timestamp))
// Orders: POST /api/v1/futures/order, DELETE /api/v1/futures/order
// Positions: GET /api/v1/futures/positions
// Balance: GET /api/v1/futures/balance
// WS: wss://stream.toobit.com/quote/ws/v1 for orderbook
// Side mapping: BUY_OPEN, SELL_OPEN, BUY_CLOSE, SELL_CLOSE
// Rate limit: Standard REST limits
// =============================================================================

const (
	toobitRESTBase = "https://api.toobit.com"
	toobitWSURL    = "wss://stream.toobit.com/quote/ws/v1"
)

// ToobitInstrumentInfo holds minimum quantity constraints from exchangeInfo
type ToobitInstrumentInfo struct {
	Symbol       string
	ContractSize float64 // Base asset per contract (e.g., 0.001 for BTC); 0 for spot
	MinQty       float64 // Minimum quantity in contract count (LOT_SIZE minQty for futures)
	StepSize     float64 // Quantity step in contract count (LOT_SIZE stepSize for futures)
	MinNotional  float64 // Minimum notional value in USDT (MIN_NOTIONAL minNotional)
}

// ToobitClient implements Exchange and PriceFeed for Toobit
type ToobitClient struct {
	apiKey      string
	apiSecret   string
	baseURL     string
	wsURL       string
	httpClient  *http.Client
	feeBps      float64
	symbols     map[string]string // normalized pair → exchange symbol
	instruments map[string]ToobitInstrumentInfo // REST futures symbol → contract info
	log         *zap.Logger

	// lastExchangeInfo retains the raw /api/v1/exchangeInfo response so that
	// pre-flight validation can extract fields (tickSize, maxQty) that aren't
	// kept in the existing ToobitInstrumentInfo struct. Set by refreshExchangeInfo.
	lastExchangeInfo []byte
}

// NewToobitClient creates a Toobit trading client
func NewToobitClient(apiKey, apiSecret string, log *zap.Logger) *ToobitClient {
	return &ToobitClient{
		apiKey:      apiKey,
		apiSecret:   apiSecret,
		baseURL:     toobitRESTBase,
		wsURL:       toobitWSURL,
		httpClient:  &http.Client{Timeout: 10 * time.Second},
		feeBps:      10.0, // 0.10% taker fee — Toobit standard
		symbols:     nil,  // Use dynamic mapping
		instruments: make(map[string]ToobitInstrumentInfo),
		log:         log,
	}
}

func (c *ToobitClient) Name() string    { return "toobit" }
func (c *ToobitClient) FeesBps() float64 { return c.feeBps }

func (c *ToobitClient) MinBaseQty(symbol string) float64 {
	restSym := restFuturesSymbol(symbol)
	if info, ok := c.instruments[restSym]; ok && info.ContractSize > 0 && info.MinQty > 0 {
		return info.MinQty * info.ContractSize
	}
	return 0
}

// GetInstrumentMeta fetches instrument constraints for the given symbol.
// Endpoint: GET https://api.toobit.com/api/v1/exchangeInfo
// Parsed fields (per contract):
//   contractMultiplier — base units per contract (e.g. "0.001" BTC)
//   filters[].filterType=PRICE_FILTER → tickSize
//   filters[].filterType=LOT_SIZE     → minQty, maxQty, stepSize (in contracts)
//   filters[].filterType=MIN_NOTIONAL → minNotional (USDT)
//
// Toobit LOT_SIZE values are in CONTRACT count; we multiply by contractMultiplier
// to express min_qty / lot_step / max_qty in base units (matches strategy units).
func (c *ToobitClient) GetInstrumentMeta(ctx context.Context, symbol string) (InstrumentMeta, error) {
	restSym := restFuturesSymbol(symbol)

	// Refresh local cache from /api/v1/exchangeInfo. Init() may have populated
	// it at startup; if missing, fetch fresh. We always re-fetch here so a
	// long-running trader picks up exchange-side changes when the meta cache
	// expires (1h TTL).
	if err := c.refreshExchangeInfo(ctx); err != nil {
		// fall through — we may still have stale cache
		c.log.Warn("toobit: exchangeInfo refresh failed", zap.String("symbol", symbol), zap.Error(err))
	}

	info, ok := c.instruments[restSym]
	if !ok {
		return InstrumentMeta{}, fmt.Errorf("toobit: instrument %s not in exchangeInfo", restSym)
	}
	cs := info.ContractSize
	if cs <= 0 {
		cs = 1 // spot or unknown contract — treat 1:1
	}

	// Tick size lives in PRICE_FILTER; we re-parse it because it isn't kept
	// in the existing ToobitInstrumentInfo struct. Fetch directly from the
	// raw exchangeInfo response cached by refreshExchangeInfo.
	tick, maxQtyContracts := c.tickAndMaxQty(restSym)

	meta := InstrumentMeta{
		Symbol:         symbol,
		MinNotionalUSD: info.MinNotional, // already USDT
		MinQty:         info.MinQty * cs,
		LotStep:        info.StepSize * cs,
		TickSize:       tick,
		MaxQty:         maxQtyContracts * cs,
	}
	return meta, nil
}

// refreshExchangeInfo re-runs the exchangeInfo fetch and populates c.instruments
// plus c.lastExchangeInfo (used by tickAndMaxQty). Returns nil on success.
func (c *ToobitClient) refreshExchangeInfo(ctx context.Context) error {
	fullURL := c.baseURL + "/api/v1/exchangeInfo"
	req, err := http.NewRequestWithContext(ctx, "GET", fullURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("toobit exchangeInfo status %d", resp.StatusCode)
	}
	c.lastExchangeInfo = body
	// Re-parse into the existing instruments map (same logic as Init).
	var ei struct {
		Contracts []struct {
			Symbol             string `json:"symbol"`
			ContractMultiplier string `json:"contractMultiplier"`
			Filters            []struct {
				FilterType  string `json:"filterType"`
				MinQty      string `json:"minQty,omitempty"`
				MaxQty      string `json:"maxQty,omitempty"`
				StepSize    string `json:"stepSize,omitempty"`
				MinNotional string `json:"minNotional,omitempty"`
				TickSize    string `json:"tickSize,omitempty"`
			} `json:"filters"`
		} `json:"contracts"`
	}
	if err := json.Unmarshal(body, &ei); err != nil {
		return err
	}
	for _, contract := range ei.Contracts {
		info := ToobitInstrumentInfo{Symbol: contract.Symbol}
		if cs, _ := strconv.ParseFloat(contract.ContractMultiplier, 64); cs > 0 {
			info.ContractSize = cs
		}
		for _, f := range contract.Filters {
			switch f.FilterType {
			case "LOT_SIZE":
				info.MinQty, _ = strconv.ParseFloat(f.MinQty, 64)
				info.StepSize, _ = strconv.ParseFloat(f.StepSize, 64)
			case "MIN_NOTIONAL":
				info.MinNotional, _ = strconv.ParseFloat(f.MinNotional, 64)
			}
		}
		c.instruments[contract.Symbol] = info
	}
	return nil
}

// tickAndMaxQty pulls tickSize (PRICE_FILTER) and maxQty (LOT_SIZE) from the
// most recently fetched exchangeInfo body. Returns 0,0 if not found.
func (c *ToobitClient) tickAndMaxQty(restSym string) (float64, float64) {
	if len(c.lastExchangeInfo) == 0 {
		return 0, 0
	}
	var ei struct {
		Contracts []struct {
			Symbol  string `json:"symbol"`
			Filters []struct {
				FilterType string `json:"filterType"`
				TickSize   string `json:"tickSize,omitempty"`
				MaxQty     string `json:"maxQty,omitempty"`
			} `json:"filters"`
		} `json:"contracts"`
	}
	if err := json.Unmarshal(c.lastExchangeInfo, &ei); err != nil {
		return 0, 0
	}
	for _, contract := range ei.Contracts {
		if contract.Symbol != restSym {
			continue
		}
		var tick, maxQty float64
		for _, f := range contract.Filters {
			switch f.FilterType {
			case "PRICE_FILTER":
				tick, _ = strconv.ParseFloat(f.TickSize, 64)
			case "LOT_SIZE":
				maxQty, _ = strconv.ParseFloat(f.MaxQty, 64)
			}
		}
		return tick, maxQty
	}
	return 0, 0
}

func (c *ToobitClient) SymbolFor(normPair string) string {
	// Remove slash: "BTC/USDT" → "BTCUSDT"
	// Replace "$" with "USDT": "SOL/$" → "SOLUSDT"
	symbol := strings.ReplaceAll(normPair, "/", "")
	symbol = strings.ReplaceAll(symbol, "$", "USDT")
	return symbol
}

// restFuturesSymbol converts WS symbol format to REST futures format
// "BTCUSDT" → "BTC-SWAP-USDT", "ETHUSDT" → "ETH-SWAP-USDT", "SOLUSDT" → "SOL-SWAP-USDT"
func restFuturesSymbol(wsSymbol string) string {
	if strings.HasSuffix(wsSymbol, "USDT") {
		base := strings.TrimSuffix(wsSymbol, "USDT")
		return base + "-SWAP-USDT"
	}
	return wsSymbol
}

// Init fetches exchangeInfo from Toobit and populates the instrument cache
func (c *ToobitClient) Init(ctx context.Context) error {
	fullURL := c.baseURL + "/api/v1/exchangeInfo"

	req, err := http.NewRequestWithContext(ctx, "GET", fullURL, nil)
	if err != nil {
		return fmt.Errorf("toobit exchangeInfo request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("toobit exchangeInfo http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("toobit exchangeInfo read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		c.log.Warn("toobit exchangeInfo status error",
			zap.Int("status", resp.StatusCode),
			zap.String("body", string(respBody)),
		)
		// Don't fail — allow client to continue without instrument info
		return nil
	}

	var exchangeInfoResp struct {
		Symbols []struct {
			Symbol string `json:"symbol"`
			Filters []struct {
				FilterType  string `json:"filterType"`
				MinQty      string `json:"minQty,omitempty"`
				StepSize    string `json:"stepSize,omitempty"`
				MinNotional string `json:"minNotional,omitempty"`
			} `json:"filters"`
		} `json:"symbols"`
		Contracts []struct {
			Symbol             string `json:"symbol"`
			ContractMultiplier string `json:"contractMultiplier"`
			Filters            []struct {
				FilterType  string `json:"filterType"`
				MinQty      string `json:"minQty,omitempty"`
				StepSize    string `json:"stepSize,omitempty"`
				MinNotional string `json:"minNotional,omitempty"`
			} `json:"filters"`
		} `json:"contracts"`
	}

	if err := json.Unmarshal(respBody, &exchangeInfoResp); err != nil {
		c.log.Warn("toobit exchangeInfo parse error", zap.Error(err))
		// Don't fail — allow client to continue
		return nil
	}

	// Parse spot symbols (if needed for spot trading in future)
	for _, sym := range exchangeInfoResp.Symbols {
		info := ToobitInstrumentInfo{
			Symbol:       sym.Symbol,
			ContractSize: 0, // 0 indicates spot
		}

		for _, filter := range sym.Filters {
			if filter.FilterType == "LOT_SIZE" {
				if filter.MinQty != "" {
					minQty, _ := strconv.ParseFloat(filter.MinQty, 64)
					info.MinQty = minQty
				}
				if filter.StepSize != "" {
					stepSize, _ := strconv.ParseFloat(filter.StepSize, 64)
					info.StepSize = stepSize
				}
			} else if filter.FilterType == "MIN_NOTIONAL" {
				if filter.MinNotional != "" {
					minNotional, _ := strconv.ParseFloat(filter.MinNotional, 64)
					info.MinNotional = minNotional
				}
			}
		}

		// Store under REST futures format key
		restSymbol := restFuturesSymbol(sym.Symbol)
		c.instruments[restSymbol] = info
	}

	// Parse contracts (futures) section — overwrites spot entries if symbol collision
	for _, contract := range exchangeInfoResp.Contracts {
		info := ToobitInstrumentInfo{
			Symbol: contract.Symbol,
		}

		// Parse contractMultiplier
		if contract.ContractMultiplier != "" {
			contractSize, _ := strconv.ParseFloat(contract.ContractMultiplier, 64)
			info.ContractSize = contractSize
		}

		// Parse filters (MinQty/StepSize/MinNotional are in contract count units)
		for _, filter := range contract.Filters {
			if filter.FilterType == "LOT_SIZE" {
				if filter.MinQty != "" {
					minQty, _ := strconv.ParseFloat(filter.MinQty, 64)
					info.MinQty = minQty
				}
				if filter.StepSize != "" {
					stepSize, _ := strconv.ParseFloat(filter.StepSize, 64)
					info.StepSize = stepSize
				}
			} else if filter.FilterType == "MIN_NOTIONAL" {
				if filter.MinNotional != "" {
					minNotional, _ := strconv.ParseFloat(filter.MinNotional, 64)
					info.MinNotional = minNotional
				}
			}
		}

		// Store under contract symbol directly (already in REST format like "BTC-SWAP-USDT")
		c.instruments[contract.Symbol] = info
	}

	// Log summary for major symbols
	if info, ok := c.instruments["BTC-SWAP-USDT"]; ok {
		c.log.Info("toobit instrument info",
			zap.String("symbol", "BTC-SWAP-USDT"),
			zap.Float64("contract_size", info.ContractSize),
			zap.Float64("min_qty", info.MinQty),
			zap.Float64("step_size", info.StepSize),
			zap.Float64("min_notional", info.MinNotional),
		)
	}
	if info, ok := c.instruments["ETH-SWAP-USDT"]; ok {
		c.log.Info("toobit instrument info",
			zap.String("symbol", "ETH-SWAP-USDT"),
			zap.Float64("contract_size", info.ContractSize),
			zap.Float64("min_qty", info.MinQty),
			zap.Float64("step_size", info.StepSize),
			zap.Float64("min_notional", info.MinNotional),
		)
	}
	if info, ok := c.instruments["SOL-SWAP-USDT"]; ok {
		c.log.Info("toobit instrument info",
			zap.String("symbol", "SOL-SWAP-USDT"),
			zap.Float64("contract_size", info.ContractSize),
			zap.Float64("min_qty", info.MinQty),
			zap.Float64("step_size", info.StepSize),
			zap.Float64("min_notional", info.MinNotional),
		)
	}

	c.log.Info("toobit exchangeInfo loaded", zap.Int("instruments", len(c.instruments)))

	// Note: Toobit only supports hedge mode (simultaneous long+short).
	// One-way mode is not available per Toobit documentation.
	// Orders must use BUY_OPEN/SELL_OPEN/BUY_CLOSE/SELL_CLOSE side values.

	return nil
}

// --- Auth helpers ---

// sign computes HMAC-SHA256 signature and returns (signature, timestamp)
// totalParams = params + "&timestamp=" + timestamp
// signature = hex(HMAC_SHA256(secret, totalParams))
func (c *ToobitClient) sign(params string) (string, int64) {
	ts := time.Now().UnixMilli()
	tsStr := strconv.FormatInt(ts, 10)
	totalParams := "timestamp=" + tsStr
	if params != "" {
		totalParams = params + "&timestamp=" + tsStr
	}

	mac := hmac.New(sha256.New, []byte(c.apiSecret))
	mac.Write([]byte(totalParams))
	signature := hex.EncodeToString(mac.Sum(nil))

	return signature, ts
}

// --- REST helpers ---

func (c *ToobitClient) doRequest(ctx context.Context, method, path, queryParams, body string) ([]byte, error) {
	fullURL := c.baseURL + path

	// Add timestamp + signature to query params
	sig, ts := c.sign(queryParams)
	fullQueryParams := queryParams
	if fullQueryParams != "" {
		fullQueryParams += "&"
	}
	fullQueryParams += "timestamp=" + strconv.FormatInt(ts, 10) + "&signature=" + sig

	if fullQueryParams != "" {
		fullURL += "?" + fullQueryParams
	}

	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("toobit request: %w", err)
	}

	req.Header.Set("X-BB-APIKEY", c.apiKey)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("toobit http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("toobit read body: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("toobit %s %s: status %d: %s", method, path, resp.StatusCode, string(respBody))
	}

	return respBody, nil
}

// adjustQuantity ensures contract quantity respects minimum constraints.
// For futures: qty is in contract count, MinQty/StepSize are also in contract count.
// MIN_NOTIONAL is in USDT and must be checked against notional = qty * contractSize * price.
// Returns (adjusted qty in contract count, was_adjusted boolean)
func (c *ToobitClient) adjustQuantity(symbol string, qty float64, price float64) (float64, bool) {
	info, ok := c.instruments[symbol]
	if !ok {
		c.log.Warn("toobit: instrument not found",
			zap.String("symbol", symbol),
		)
		return qty, false
	}

	// Compute minimum required by qty constraint (in contract count)
	minByQty := info.MinQty

	// Compute minimum required by notional constraint
	minByNotional := 0.0
	if info.MinNotional > 0 && price > 0 && info.ContractSize > 0 {
		// notional = qty * contractSize * price
		// so: qty >= minNotional / (contractSize * price)
		minByNotional = info.MinNotional / (info.ContractSize * price)
	}

	// Required minimum is the maximum of all constraints
	required := qty
	if minByQty > required {
		required = minByQty
	}
	if minByNotional > required {
		required = minByNotional
	}

	// Round up to next multiple of stepSize if specified
	if info.StepSize > 0 && required > 0 {
		required = math.Ceil(required/info.StepSize) * info.StepSize
	}

	// Check if adjustment is needed
	const epsilon = 1e-9
	if required <= qty+epsilon {
		return qty, false
	}

	c.log.Info("toobit: adjusted order quantity",
		zap.String("symbol", symbol),
		zap.Float64("original_qty", qty),
		zap.Float64("adjusted_qty", required),
		zap.Float64("min_qty", info.MinQty),
		zap.Float64("min_notional_usdt", info.MinNotional),
	)

	return required, true
}

// --- Exchange interface ---

func (c *ToobitClient) PlaceOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	// Map our side enum to Toobit side enum: buy → "BUY_OPEN"/"BUY_CLOSE", sell → "SELL_OPEN"/"SELL_CLOSE"
	toobitSide := "BUY_OPEN"
	if req.Side == SideSell {
		toobitSide = "SELL_OPEN"
	}
	if req.ReduceOnly {
		if req.Side == SideBuy {
			toobitSide = "BUY_CLOSE"
		} else {
			toobitSide = "SELL_CLOSE"
		}
	}

	// Map order type. Toobit futures uses type=LIMIT+priceType=MARKET for market orders;
	// bare type=MARKET is rejected with error -1116.
	toobitType := "LIMIT"
	isMarket := req.Type == OrderTypeMarket

	// Convert base asset units to contract count
	restSymbol := restFuturesSymbol(req.Symbol)
	size := req.Size
	info, ok := c.instruments[restSymbol]
	if ok && info.ContractSize > 0 {
		// size is in base asset units (e.g., 0.001 BTC)
		// Convert to contract count: qty_contracts = size / contractSize
		contracts := size / info.ContractSize
		contracts = math.Round(contracts)
		if contracts < 1 {
			return nil, fmt.Errorf("toobit: order size %.6f %s (%.1f contracts) below minimum 1 contract (contract_size=%.4f)", size, restSymbol, size/info.ContractSize, info.ContractSize)
		}
		size = contracts
	}

	// Adjust quantity to respect minimum constraints (now in contract count)
	if adjusted, changed := c.adjustQuantity(restSymbol, size, req.Price); changed {
		size = adjusted
	}

	// Build query params
	params := url.Values{}
	params.Set("symbol", restSymbol)
	params.Set("side", toobitSide)
	params.Set("type", toobitType)
	if isMarket {
		params.Set("priceType", "MARKET")
	}
	params.Set("quantity", strconv.FormatFloat(size, 'f', -1, 64))
	if req.Type == OrderTypeLimit {
		params.Set("price", strconv.FormatFloat(req.Price, 'f', -1, 64))
	}

	// Map time-in-force
	tif := "GTC"
	if req.TimeInForce == TifIOC {
		tif = "IOC"
	} else if req.TimeInForce == TifFOK {
		tif = "FOK"
	}
	params.Set("timeInForce", tif)

	if req.ClientID != "" {
		params.Set("newClientOrderId", req.ClientID)
	}

	respBody, err := c.doRequest(ctx, "POST", "/api/v1/futures/order", params.Encode(), "")
	if err != nil {
		return nil, err
	}

	// Log raw response for debugging order issues
	c.log.Info("toobit order raw response",
		zap.String("symbol", restSymbol),
		zap.String("side", toobitSide),
		zap.Float64("qty", size),
		zap.Bool("market", isMarket),
		zap.String("raw", string(respBody)),
	)

	type orderResp struct {
		OrderID     string `json:"orderId"`
		ClientID    string `json:"clientOrderId"`
		Symbol      string `json:"symbol"`
		Side        string `json:"side"`
		Type        string `json:"type"`
		Price       string `json:"price"`
		AvgPrice    string `json:"avgPrice"`
		OrigQty     string `json:"origQty"`
		ExecutedQty string `json:"executedQty"`
		Status      string `json:"status"`
		Timestamp   int64  `json:"timestamp"`
	}
	var resp orderResp
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("toobit parse order: %w", err)
	}

	// For market orders (priceType=MARKET), Toobit returns PENDING_NEW immediately.
	// Poll up to 5 times (300ms apart) until status is terminal.
	if isMarket && resp.OrderID != "" {
		for i := 0; i < 5; i++ {
			s := resp.Status
			if s == "FILLED" || s == "filled" || s == "CANCELLED" || s == "cancelled" || s == "REJECTED" || s == "rejected" {
				break
			}
			time.Sleep(300 * time.Millisecond)
			qp := url.Values{}
			qp.Set("orderId", resp.OrderID)
			qp.Set("symbol", restSymbol)
			body, err := c.doRequest(ctx, "GET", "/api/v1/futures/order", qp.Encode(), "")
			if err != nil {
				break
			}
			var polled orderResp
			if err := json.Unmarshal(body, &polled); err != nil {
				break
			}
			resp = polled
		}
	}

	side := SideBuy
	if toobitSide == "SELL_OPEN" || toobitSide == "SELL_CLOSE" {
		side = SideSell
	}

	// Parse quantity: use executedQty only (OrigQty fallback masks unfilled/rejected orders)
	filledSize, _ := strconv.ParseFloat(resp.ExecutedQty, 64)

	// Parse fill price: avgPrice is set after fill, fall back to price
	filledPrice, _ := strconv.ParseFloat(resp.AvgPrice, 64)
	if filledPrice == 0 {
		filledPrice, _ = strconv.ParseFloat(resp.Price, 64)
	}

	// Map status
	status := resp.Status
	if resp.Status == "filled" || resp.Status == "FILLED" {
		status = "filled"
	} else if resp.Status == "partial" || resp.Status == "PARTIAL_FILLED" {
		status = "partial"
	} else if resp.Status == "cancelled" || resp.Status == "CANCELLED" {
		status = "cancelled"
	} else if resp.Status == "rejected" || resp.Status == "REJECTED" {
		status = "rejected"
	}

	ts := time.UnixMilli(resp.Timestamp)

	return &OrderResult{
		OrderID:     resp.OrderID,
		ClientID:    resp.ClientID,
		Symbol:      resp.Symbol,
		Side:        side,
		FilledSize:  filledSize,
		FilledPrice: filledPrice,
		Status:      status,
		Timestamp:   ts,
		RawJSON:     string(respBody),
	}, nil
}

func (c *ToobitClient) CancelOrder(ctx context.Context, orderID string) error {
	params := url.Values{}
	params.Set("orderId", orderID)

	_, err := c.doRequest(ctx, "DELETE", "/api/v1/futures/order", params.Encode(), "")
	return err
}

func (c *ToobitClient) PlaceSpotOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	// Map our side enum to Toobit spot side: buy → "BUY", sell → "SELL"
	toobitSide := "BUY"
	if req.Side == SideSell {
		toobitSide = "SELL"
	}

	// Map order type. Toobit spot (like futures) uses type=LIMIT+priceType=MARKET for market orders.
	toobitType := "LIMIT"
	isMarket := req.Type == OrderTypeMarket

	// For spot, size is already in base asset units (no contract conversion needed)
	size := req.Size

	// Adjust quantity to respect minimum constraints
	if adjusted, changed := c.adjustQuantity(req.Symbol, size, req.Price); changed {
		size = adjusted
	}

	// Build query params
	params := url.Values{}
	params.Set("symbol", req.Symbol)
	params.Set("side", toobitSide)
	params.Set("type", toobitType)
	if isMarket {
		params.Set("priceType", "MARKET")
	}
	params.Set("quantity", strconv.FormatFloat(size, 'f', 8, 64))
	// LIMIT type always needs a price; for priceType=MARKET the exchange uses it as a cap/floor only
	if req.Price > 0 {
		params.Set("price", strconv.FormatFloat(req.Price, 'f', 2, 64))
	}

	// Map time-in-force
	tif := "GTC"
	if req.TimeInForce == TifIOC {
		tif = "IOC"
	} else if req.TimeInForce == TifFOK {
		tif = "FOK"
	}
	params.Set("timeInForce", tif)

	if req.ClientID != "" {
		params.Set("newClientOrderId", req.ClientID)
	}

	respBody, err := c.doRequest(ctx, "POST", "/api/v1/spot/order", params.Encode(), "")
	if err != nil {
		return nil, err
	}

	type orderResp struct {
		OrderID     string `json:"orderId"`
		ClientID    string `json:"clientOrderId"`
		Symbol      string `json:"symbol"`
		Side        string `json:"side"`
		Type        string `json:"type"`
		Price       string `json:"price"`
		AvgPrice    string `json:"avgPrice"`
		OrigQty     string `json:"origQty"`
		ExecutedQty string `json:"executedQty"`
		Status      string `json:"status"`
		Timestamp   int64  `json:"timestamp"`
	}
	var resp orderResp
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("toobit parse spot order: %w", err)
	}

	// For market orders, poll up to 5 times (300ms apart) until status is terminal
	if isMarket && resp.OrderID != "" {
		for i := 0; i < 5; i++ {
			s := resp.Status
			if s == "FILLED" || s == "filled" || s == "CANCELLED" || s == "cancelled" || s == "REJECTED" || s == "rejected" {
				break
			}
			time.Sleep(300 * time.Millisecond)
			qp := url.Values{}
			qp.Set("orderId", resp.OrderID)
			qp.Set("symbol", req.Symbol)
			body, err := c.doRequest(ctx, "GET", "/api/v1/spot/order", qp.Encode(), "")
			if err != nil {
				break
			}
			var polled orderResp
			if err := json.Unmarshal(body, &polled); err != nil {
				break
			}
			resp = polled
		}
	}

	side := SideBuy
	if toobitSide == "SELL" {
		side = SideSell
	}

	// Parse quantity: use executedQty only (OrigQty fallback masks unfilled/rejected orders)
	filledSize, _ := strconv.ParseFloat(resp.ExecutedQty, 64)

	// Parse fill price: avgPrice is set after fill, fall back to price
	filledPrice, _ := strconv.ParseFloat(resp.AvgPrice, 64)
	if filledPrice == 0 {
		filledPrice, _ = strconv.ParseFloat(resp.Price, 64)
	}

	// Map status
	status := resp.Status
	if resp.Status == "filled" || resp.Status == "FILLED" {
		status = "filled"
	} else if resp.Status == "partial" || resp.Status == "PARTIAL_FILLED" {
		status = "partial"
	} else if resp.Status == "cancelled" || resp.Status == "CANCELLED" {
		status = "cancelled"
	} else if resp.Status == "rejected" || resp.Status == "REJECTED" {
		status = "rejected"
	}

	ts := time.UnixMilli(resp.Timestamp)

	return &OrderResult{
		OrderID:     resp.OrderID,
		ClientID:    resp.ClientID,
		Symbol:      resp.Symbol,
		Side:        side,
		FilledSize:  filledSize,
		FilledPrice: filledPrice,
		Status:      status,
		Timestamp:   ts,
		RawJSON:     string(respBody),
	}, nil
}

func (c *ToobitClient) GetPositions(ctx context.Context) ([]Position, error) {
	respBody, err := c.doRequest(ctx, "GET", "/api/v1/futures/positions", "", "")
	if err != nil {
		return nil, err
	}

	// Log raw response first for debugging
	rawLen := len(respBody)
	if rawLen > 500 {
		rawLen = 500
	}
	c.log.Info("toobit GetPositions raw",
		zap.String("raw_preview", string(respBody[:rawLen])),
	)

	type posItem struct {
		Symbol            string `json:"symbol"`
		Side              string `json:"side"`         // LONG or SHORT
		AvgPrice          string `json:"avgPrice"`
		Position          string `json:"position"`     // position size (contract count)
		Total             string `json:"total"`        // may be empty — some API versions use "position" instead
		Available         string `json:"available"`
		LiquidationPrice  string `json:"liquidationPrice"`
		Margin            string `json:"margin"`
		Leverage          string `json:"leverage"`
	}

	var items []posItem
	if err := json.Unmarshal(respBody, &items); err != nil {
		// Toobit may wrap in {"code":0,"data":[...]} — try unwrapping
		var wrapped struct {
			Code int       `json:"code"`
			Data []posItem `json:"data"`
		}
		if err2 := json.Unmarshal(respBody, &wrapped); err2 == nil && len(wrapped.Data) > 0 {
			items = wrapped.Data
			c.log.Info("toobit positions: unwrapped from {data:[...]}", zap.Int("count", len(items)))
		} else {
			return nil, fmt.Errorf("toobit parse positions: %w (raw: %s)", err, string(respBody[:rawLen]))
		}
	}

	c.log.Info("toobit GetPositions parsed", zap.Int("items_count", len(items)))

	positions := make([]Position, 0, len(items))
	for _, item := range items {
		// Toobit API may return size in "position", "total", or "available" field
		total, _ := strconv.ParseFloat(item.Position, 64)
		if total == 0 {
			total, _ = strconv.ParseFloat(item.Total, 64)
		}
		if total == 0 {
			total, _ = strconv.ParseFloat(item.Available, 64)
		}
		if total == 0 {
			continue
		}

		// Map side: LONG → SideBuy, SHORT → SideSell
		side := SideBuy
		if item.Side == "SHORT" {
			side = SideSell
		}

		avgPrice, _ := strconv.ParseFloat(item.AvgPrice, 64)
		liqPrice, _ := strconv.ParseFloat(item.LiquidationPrice, 64)

		// Convert REST symbol (SOL-SWAP-USDT) to WS symbol (SOLUSDT) for consistency
		// with SymbolFor() which returns WS format. This ensures balancer matching works.
		wsSymbol := item.Symbol
		if strings.Contains(wsSymbol, "-SWAP-") {
			// "SOL-SWAP-USDT" → "SOLUSDT"
			parts := strings.Split(wsSymbol, "-SWAP-")
			if len(parts) == 2 {
				wsSymbol = parts[0] + parts[1]
			}
		}

		// Convert contract count to base units using contractSize
		baseSize := total
		restSym := item.Symbol
		if info, ok := c.instruments[restSym]; ok && info.ContractSize > 0 {
			baseSize = total * info.ContractSize
		}

		c.log.Info("toobit position item",
			zap.String("symbol", item.Symbol),
			zap.String("ws_symbol", wsSymbol),
			zap.String("side", item.Side),
			zap.String("position_field", item.Position),
			zap.String("total_field", item.Total),
			zap.String("available_field", item.Available),
			zap.Float64("parsed_total", total),
			zap.Float64("base_size", baseSize),
			zap.String("rest_sym_for_instruments", restSym),
		)

		positions = append(positions, Position{
			Symbol:        wsSymbol,
			Side:          side,
			Size:          baseSize,
			EntryPrice:    avgPrice,
			UnrealizedPnL: 0, // Toobit response doesn't include UnPnL directly
			LiquidationPx: liqPrice,
			Timestamp:     time.Now(),
		})
	}
	return positions, nil
}

func (c *ToobitClient) GetBalance(ctx context.Context, currency string) (*Balance, error) {
	respBody, err := c.doRequest(ctx, "GET", "/api/v1/futures/balance", "", "")
	if err != nil {
		return nil, err
	}

	var items []struct {
		Asset              string  `json:"asset"`
		Balance            string  `json:"balance"`
		AvailableBalance   string  `json:"availableBalance"`
		CrossUnPnl         string  `json:"crossUnPnl"`
	}
	if err := json.Unmarshal(respBody, &items); err != nil {
		return nil, fmt.Errorf("toobit parse balance: %w", err)
	}

	// Find USDT asset
	for _, item := range items {
		if item.Asset == "USDT" {
			total, _ := strconv.ParseFloat(item.Balance, 64)
			available, _ := strconv.ParseFloat(item.AvailableBalance, 64)
			unPnl, _ := strconv.ParseFloat(item.CrossUnPnl, 64)

			return &Balance{
				Currency:      "USDT",
				Total:         total,
				Available:     available,
				UnrealizedPnL: unPnl,
				Timestamp:     time.Now(),
			}, nil
		}
	}

	// USDT not in response — return zero balance (deposit may be pending)
	return &Balance{
		Currency:  "USDT",
		Total:     0,
		Available: 0,
		Timestamp: time.Now(),
	}, nil
}

func (c *ToobitClient) CloseAllPositions(ctx context.Context) (int, error) {
	positions, err := c.GetPositions(ctx)
	if err != nil {
		return 0, fmt.Errorf("toobit get positions: %w", err)
	}
	closed := 0
	for _, pos := range positions {
		closeSide := SideSell
		if pos.Side == SideSell {
			closeSide = SideBuy
		}
		req := OrderRequest{
			Symbol:      pos.Symbol,
			Side:        closeSide,
			Type:        OrderTypeMarket,
			Size:        pos.Size,
			TimeInForce: TifIOC,
			ReduceOnly:  true,
			ClientID:    fmt.Sprintf("close_all_%d", time.Now().UnixNano()),
		}
		_, err := c.PlaceOrder(ctx, req)
		if err != nil {
			c.log.Error("close position failed", zap.String("symbol", pos.Symbol), zap.Error(err))
			continue
		}
		closed++
	}
	return closed, nil
}

func (c *ToobitClient) GetSpotBalances(ctx context.Context) (map[string]float64, error) {
	respBody, err := c.doRequest(ctx, "GET", "/api/v1/account", "", "")
	if err != nil {
		return nil, err
	}

	// Toobit (Binance-compatible) returns {"balances": [...]} or bare array
	type balItem struct {
		Asset  string `json:"asset"`
		Free   string `json:"free"`
		Locked string `json:"locked"`
	}
	var items []balItem

	// Try wrapped format first: {"balances": [...]}
	var wrapped struct {
		Balances []balItem `json:"balances"`
	}
	if err := json.Unmarshal(respBody, &wrapped); err == nil && len(wrapped.Balances) > 0 {
		items = wrapped.Balances
	} else if err := json.Unmarshal(respBody, &items); err != nil {
		return nil, fmt.Errorf("toobit parse account: %w (raw: %.200s)", err, string(respBody))
	}

	balances := make(map[string]float64)
	for _, item := range items {
		free, _ := strconv.ParseFloat(item.Free, 64)
		if free > 0 {
			balances[item.Asset] = free
		}
	}

	return balances, nil
}

// GetSpotBalance implements SpotBalancer — returns spot wallet balance for a single currency.
func (c *ToobitClient) GetSpotBalance(ctx context.Context, currency string) (*Balance, error) {
	respBody, err := c.doRequest(ctx, "GET", "/api/v1/account", "", "")
	if err != nil {
		return nil, err
	}

	rawLen := len(respBody)
	if rawLen > 500 {
		rawLen = 500
	}
	c.log.Info("toobit GetSpotBalance raw",
		zap.String("raw_preview", string(respBody[:rawLen])),
	)

	type balItem struct {
		Asset  string `json:"asset"`
		Free   string `json:"free"`
		Locked string `json:"locked"`
	}
	var items []balItem

	if err := json.Unmarshal(respBody, &items); err != nil {
		var wrapped struct {
			Balances []balItem `json:"balances"`
		}
		if err2 := json.Unmarshal(respBody, &wrapped); err2 == nil {
			items = wrapped.Balances
		} else {
			return nil, fmt.Errorf("toobit parse spot balance: %w (raw: %s)", err, string(respBody[:rawLen]))
		}
	}

	for _, item := range items {
		if item.Asset == currency {
			free, _ := strconv.ParseFloat(item.Free, 64)
			locked, _ := strconv.ParseFloat(item.Locked, 64)
			return &Balance{
				Currency:  currency,
				Total:     free + locked,
				Available: free,
				Timestamp: time.Now(),
			}, nil
		}
	}

	return &Balance{
		Currency:  currency,
		Total:     0,
		Available: 0,
		Timestamp: time.Now(),
	}, nil
}

// --- PriceFeed interface (WS orderbook) ---

func (c *ToobitClient) Subscribe(ctx context.Context, symbols []string) (<-chan TopOfBook, error) {
	ch := make(chan TopOfBook, 256)

	go func() {
		defer close(ch)
		backoff := time.Second
		for {
			if ctx.Err() != nil {
				return
			}
			conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.wsURL, nil)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				c.log.Error("toobit ws dial", zap.Error(err), zap.Duration("retry_in", backoff))
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < 30*time.Second {
					backoff *= 2
				}
				continue
			}
			backoff = time.Second // reset on successful connect

			// Subscribe to depth for each symbol
			subErr := false
			for _, symbol := range symbols {
				subMsg := map[string]interface{}{
					"symbol": symbol,
					"topic":  "depth",
					"event":  "sub",
					"params": map[string]interface{}{
						"binary": false,
					},
				}
				if err := conn.WriteJSON(subMsg); err != nil {
					c.log.Error("toobit ws subscribe", zap.Error(err))
					subErr = true
					break
				}
			}
			if subErr {
				conn.Close()
				continue
			}

			c.log.Info("toobit ws connected", zap.Strings("symbols", symbols))

			// inner read loop
			for {
				select {
				case <-ctx.Done():
					conn.Close()
					return
				default:
				}

				_, msg, err := conn.ReadMessage()
				if err != nil {
					if ctx.Err() == nil {
						c.log.Error("toobit ws read", zap.Error(err))
					}
					conn.Close()
					break
				}

				// Handle ping/pong
				var pingMsg map[string]interface{}
				if err := json.Unmarshal(msg, &pingMsg); err == nil {
					if _, ok := pingMsg["ping"]; ok {
						pongMsg := map[string]interface{}{
							"pong": pingMsg["ping"],
						}
						_ = conn.WriteJSON(pongMsg)
						continue
					}
				}

				// Parse depth message
				var frame struct {
					Symbol   string `json:"symbol"`
					Topic    string `json:"topic"`
					Data     []struct {
						Symbol    string        `json:"s"`
						Timestamp int64         `json:"t"`
						Bids      []interface{} `json:"b"` // [["price", "qty"], ...]
						Asks      []interface{} `json:"a"` // [["price", "qty"], ...]
					} `json:"data"`
					Final    bool  `json:"f"`
					SendTime int64 `json:"sendTime"`
				}
				if err := json.Unmarshal(msg, &frame); err != nil {
					continue
				}
				if frame.Topic != "depth" {
					continue
				}

				for _, d := range frame.Data {
					// Extract best bid (first in array) and best ask (first in array)
					var bestBid, bestAsk float64
					var bidSize, askSize float64

					if len(d.Bids) > 0 {
						if bidArr, ok := d.Bids[0].([]interface{}); ok && len(bidArr) >= 2 {
							if bidPrice, ok := bidArr[0].(string); ok {
								bestBid, _ = strconv.ParseFloat(bidPrice, 64)
							}
							if bidQty, ok := bidArr[1].(string); ok {
								bidSize, _ = strconv.ParseFloat(bidQty, 64)
							}
						}
					}

					if len(d.Asks) > 0 {
						if askArr, ok := d.Asks[0].([]interface{}); ok && len(askArr) >= 2 {
							if askPrice, ok := askArr[0].(string); ok {
								bestAsk, _ = strconv.ParseFloat(askPrice, 64)
							}
							if askQty, ok := askArr[1].(string); ok {
								askSize, _ = strconv.ParseFloat(askQty, 64)
							}
						}
					}

					tob := TopOfBook{
						Exchange:  "toobit",
						Symbol:    d.Symbol,
						BidPrice:  bestBid,
						BidSize:   bidSize,
						AskPrice:  bestAsk,
						AskSize:   askSize,
						Timestamp: time.UnixMilli(d.Timestamp),
					}
					if tob.BidPrice <= 0 || tob.AskPrice <= 0 || tob.BidPrice >= tob.AskPrice {
						continue
					}
					select {
					case ch <- tob:
					default:
					}
				}
			}
			// if here: inner loop broke due to error, outer loop will reconnect
			if ctx.Err() != nil {
				return
			}
		}
	}()

	return ch, nil
}

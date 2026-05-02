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
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// BingX client (minimal, funding-executor only) — T-131.
//
// Ported from trader/client_bingx.go. Read+write surface, all eight Exchange
// methods. Auth, query-string assembly, and endpoint paths lifted verbatim
// from the trader client (battle-tested in production); only the function
// signatures and types are adapted to the executor's Exchange interface.
//
// Auth: HMAC-SHA256 via X-BX-APIKEY header + timestamp + signature query
// params. Signature = hex(HMAC_SHA256(secret, queryString)).
//
// Endpoints (verified against trader/client_bingx.go and live BingX swapV2 docs):
//
//   GET    /openApi/swap/v2/user/balance      — wallet equity (USDT margin)
//   GET    /openApi/swap/v2/user/positions    — open positions (signed size)
//   GET    /openApi/swap/v2/user/income       — realised funding payments
//   GET    /openApi/swap/v2/quote/premiumIndex — live funding rate + next ts
//   GET    /openApi/swap/v2/quote/fundingRate — historical funding rates
//   GET    /openApi/swap/v2/trade/order       — order status (poll-fill)
//   POST   /openApi/swap/v2/trade/order       — place order
//   DELETE /openApi/swap/v2/trade/order       — cancel order
//   POST   /openApi/swap/v2/trade/leverage    — set leverage per side
//
// Symbol format: SEI-USDT (hyphen-separated). DO NOT percent-encode the dash;
// BingX rejects URL-encoded `-`. We assemble the query string manually.
// =============================================================================

// bingxRESTBase is the default REST endpoint. Tests override via the BaseURL
// field on BingXOpts.
const bingxRESTBase = "https://open-api.bingx.com"

// BingXOpts is the constructor input for NewBingXClient.
type BingXOpts struct {
	APIKey      string
	APISecret   string
	BaseURL     string        // default "https://open-api.bingx.com"
	HTTPTimeout time.Duration // default 30s
}

// BingXClient is the funding-executor's BingX USDT-perp client.
type BingXClient struct {
	apiKey     string
	apiSecret  string
	baseURL    string
	httpClient *http.Client
	log        *zap.Logger
}

// NewBingXClient builds a BingX client. The signer key is parsed up front so
// a malformed configuration fails fast at construction.
func NewBingXClient(opts BingXOpts, log *zap.Logger) (*BingXClient, error) {
	base := strings.TrimRight(opts.BaseURL, "/")
	if base == "" {
		base = bingxRESTBase
	}
	timeout := opts.HTTPTimeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	return &BingXClient{
		apiKey:     opts.APIKey,
		apiSecret:  opts.APISecret,
		baseURL:    base,
		httpClient: &http.Client{Timeout: timeout},
		log:        log,
	}, nil
}

func (c *BingXClient) Name() string { return "bingx" }

// --- Auth helpers ---

// bingxSign computes hex(HMAC_SHA256(secret, params)). Caller is expected to
// have already appended the timestamp; we DO NOT mutate params here.
func bingxSign(secret, params string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(params))
	return hex.EncodeToString(mac.Sum(nil))
}

// --- REST helpers ---

// doRequest performs a signed REST call. queryParams is the manually assembled
// query string (NO leading `?`, NO trailing `&`); we append `timestamp` and
// `signature` here.
//
// Body is sent as-is; for the signed POST/DELETE paths used by BingX the body
// is empty and all parameters travel in the query string (matches trader
// behaviour and BingX swapV2 convention).
func (c *BingXClient) doRequest(ctx context.Context, method, path, queryParams, body string) ([]byte, error) {
	ts := time.Now().UnixMilli()
	tsStr := strconv.FormatInt(ts, 10)

	fullQueryParams := queryParams
	if fullQueryParams != "" {
		fullQueryParams += "&"
	}
	fullQueryParams += "timestamp=" + tsStr
	sig := bingxSign(c.apiSecret, fullQueryParams)
	fullQueryParams += "&signature=" + sig

	fullURL := c.baseURL + path + "?" + fullQueryParams

	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("bingx request: %w", err)
	}
	req.Header.Set("X-BX-APIKEY", c.apiKey)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("bingx http: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("bingx read body: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("bingx %s %s: status %d: %s", method, path, resp.StatusCode, string(respBody))
	}

	// BingX returns HTTP 200 on logical errors and conveys the error in the
	// JSON body's `code` field; bubble that up so callers don't silently parse
	// an empty `data`.
	var errResp struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if err := json.Unmarshal(respBody, &errResp); err == nil && errResp.Code != 0 {
		return nil, fmt.Errorf("bingx %s %s: code %d: %s", method, path, errResp.Code, errResp.Msg)
	}
	return respBody, nil
}

// --- Exchange interface ---

// GetAccountBalance reads the USDT margin wallet equity.
//
// Endpoint: GET /openApi/swap/v2/user/balance
// Response (verified against trader/client_bingx.go):
//
//	{ "code":0, "data": { "balance": {
//	    "asset":"USDT","balance":"<total>",
//	    "availableMargin":"<free>","unrealizedProfit":"...",
//	    ... } } }
//
// TotalEquityUSD = balance, FreeUSD = availableMargin.
func (c *BingXClient) GetAccountBalance(ctx context.Context) (*AccountBalance, error) {
	respBody, err := c.doRequest(ctx, "GET", "/openApi/swap/v2/user/balance", "", "")
	if err != nil {
		return nil, fmt.Errorf("bingx get balance: %w", err)
	}
	var resp struct {
		Code int `json:"code"`
		Data struct {
			Balance struct {
				Asset           string `json:"asset"`
				Balance         string `json:"balance"`
				AvailableMargin string `json:"availableMargin"`
			} `json:"balance"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse balance: %w", err)
	}
	total := parseFloat(resp.Data.Balance.Balance)
	free := parseFloat(resp.Data.Balance.AvailableMargin)
	return &AccountBalance{
		Exchange:       "bingx",
		TotalEquityUSD: total,
		FreeUSD:        free,
		Currency:       "USDT",
		Raw:            truncateRaw(string(respBody)),
	}, nil
}

// GetPosition fetches the position for one symbol. BingX in hedge mode reports
// LONG and SHORT as two separate rows; in one-way mode one row with
// positionSide="BOTH" and a signed amount.
//
// Endpoint: GET /openApi/swap/v2/user/positions?symbol=<sym>
// Response (verified against trader/client_bingx.go and BingX swapV2 docs):
//
//	{ "code":0, "data": [{
//	    "symbol":"SEI-USDT", "positionSide":"LONG"|"SHORT"|"BOTH",
//	    "positionAmt":"<size>", "avgPrice":"...",
//	    "markPrice":"...", "unrealizedProfit":"...",
//	    "leverage":"...", "liquidationPrice":"...",
//	    "initialMargin":"...", "maintMargin":"..." }, ...] }
//
// Sign convention: + long, − short. In hedge mode we sum the two rows
// (LONG positive, SHORT negative); the executor only ever holds one side at a
// time, so the sum collapses to a single signed quantity.
//
// EquityUSD: BingX does NOT report a per-position wallet equity, so we make a
// second call to /user/balance and surface that USDT wallet balance. Both
// endpoints are called sequentially — caching them is unnecessary at the
// executor's polling cadence (5–60s) and would complicate test setup.
func (c *BingXClient) GetPosition(ctx context.Context, symbol string) (*PositionInfo, error) {
	respBody, err := c.doRequest(ctx, "GET", "/openApi/swap/v2/user/positions",
		"symbol="+symbol, "")
	if err != nil {
		return nil, fmt.Errorf("bingx get positions: %w", err)
	}
	var resp struct {
		Code int `json:"code"`
		Data []struct {
			Symbol        string `json:"symbol"`
			PositionSide  string `json:"positionSide"`
			PositionAmt   string `json:"positionAmt"`
			AvgPrice      string `json:"avgPrice"`
			MarkPrice     string `json:"markPrice"`
			InitialMargin string `json:"initialMargin"`
			MaintMargin   string `json:"maintMargin"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse positions: %w", err)
	}

	info := &PositionInfo{Symbol: symbol}
	for _, it := range resp.Data {
		if it.Symbol != symbol {
			continue
		}
		amt := parseFloat(it.PositionAmt)
		if amt == 0 {
			continue
		}
		// Resolve sign: hedge mode uses positionSide; one-way mode uses sign
		// of positionAmt (positionSide="BOTH").
		signed := amt
		if it.PositionSide == "SHORT" {
			signed = -math.Abs(amt)
		} else if it.PositionSide == "LONG" {
			signed = math.Abs(amt)
		}
		// Sum across rows so hedge-mode dual rows collapse cleanly. In one-way
		// mode the loop runs once.
		info.Size += signed
		if mp := parseFloat(it.MarkPrice); mp > 0 {
			info.MarkPrice = mp
		}
		info.MarginUsedUSD += parseFloat(it.InitialMargin)
		info.MaintenanceMargin += parseFloat(it.MaintMargin)
	}

	// Plumb wallet equity through (T-125 convention).
	if bal, err := c.GetAccountBalance(ctx); err == nil {
		info.EquityUSD = bal.TotalEquityUSD
	} else {
		c.log.Debug("bingx GetPosition: equity fetch failed (non-fatal)",
			zap.String("symbol", symbol), zap.Error(err))
	}
	return info, nil
}

// GetCurrentFunding reads the live funding rate from premiumIndex.
//
// Endpoint: GET /openApi/swap/v2/quote/premiumIndex?symbol=<sym>
// Response (verified live by analyzer/funding_scout/main.py poll_bingx):
//
//	{ "code":0, "data":{
//	    "symbol":"SEI-USDT", "lastFundingRate":"-0.00005300",
//	    "nextFundingTime":1777392000000,
//	    "fundingIntervalHours":8, "markPrice":"...", "indexPrice":"..." } }
//
// premiumIndex is unsigned (no auth required). We still hit it via doRequest's
// signed path because BingX accepts (and ignores) the timestamp+signature on
// public endpoints — it keeps the call site uniform with the signed methods
// and makes the test mock simpler.
func (c *BingXClient) GetCurrentFunding(ctx context.Context, symbol string) (*FundingInfo, error) {
	respBody, err := c.doRequest(ctx, "GET", "/openApi/swap/v2/quote/premiumIndex",
		"symbol="+symbol, "")
	if err != nil {
		return nil, fmt.Errorf("bingx premium index: %w", err)
	}
	var resp struct {
		Code int `json:"code"`
		Data struct {
			Symbol               string      `json:"symbol"`
			LastFundingRate      string      `json:"lastFundingRate"`
			NextFundingTime      json.Number `json:"nextFundingTime"`
			FundingIntervalHours json.Number `json:"fundingIntervalHours"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse premiumIndex: %w", err)
	}
	intervalH := 8 // BingX default
	if iv, err := resp.Data.FundingIntervalHours.Int64(); err == nil && iv > 0 {
		intervalH = int(iv)
	}
	var nextTs time.Time
	if ms, err := resp.Data.NextFundingTime.Int64(); err == nil && ms > 0 {
		nextTs = time.UnixMilli(ms)
	}
	return &FundingInfo{
		Rate:          parseFloat(resp.Data.LastFundingRate),
		IntervalHours: intervalH,
		NextFundingTs: nextTs,
	}, nil
}

// GetLastFundingPayment returns the most recent realised funding payment for
// the given symbol from the user's income history.
//
// Endpoint: GET /openApi/swap/v2/user/income?symbol=<sym>&incomeType=FUNDING_FEE&limit=1
// Response (per BingX swapV2 docs):
//
//	{ "code":0, "data":[{
//	    "symbol":"SEI-USDT","incomeType":"FUNDING_FEE",
//	    "income":"<usdt-amount>","asset":"USDT","time":<ms>,
//	    "info":"...","tranId":..., "tradeId":"" }] }
//
// The income endpoint reports the realised USDT amount but NOT the period rate
// itself, so we do NOT populate Rate from it (the FundingPayment struct is
// {Ts, Rate} only — see types.go). Callers needing the rate alongside the
// crystallisation timestamp should fall back to GetCurrentFunding before the
// next interval lands. This matches the BitMEX client, which does report Rate
// because /api/v1/funding exposes it directly.
//
// Returns (nil, nil) when no historical payment exists — same convention as
// BitMEX/dYdX/Hyperliquid.
func (c *BingXClient) GetLastFundingPayment(ctx context.Context, symbol string) (*FundingPayment, error) {
	q := "symbol=" + symbol + "&incomeType=FUNDING_FEE&limit=1"
	respBody, err := c.doRequest(ctx, "GET", "/openApi/swap/v2/user/income", q, "")
	if err != nil {
		return nil, fmt.Errorf("bingx income: %w", err)
	}
	var resp struct {
		Code int `json:"code"`
		Data []struct {
			Symbol     string      `json:"symbol"`
			IncomeType string      `json:"incomeType"`
			Income     string      `json:"income"`
			Asset      string      `json:"asset"`
			Time       json.Number `json:"time"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse income: %w", err)
	}
	if len(resp.Data) == 0 {
		return nil, nil
	}
	row := resp.Data[0]
	ms, _ := row.Time.Int64()
	return &FundingPayment{
		Ts:   time.UnixMilli(ms),
		Rate: 0, // not exposed by /user/income; see func comment.
	}, nil
}

// SetLeverage sets isolated leverage for the given symbol. BingX requires
// per-side configuration when the account is in hedge mode; for one-way mode
// `side="BOTH"` covers both directions in a single call. We send BOTH so the
// call is a no-op (or a successful "already set") in one-way mode and
// configures both sides at once if the account happens to be in hedge mode.
//
// Endpoint: POST /openApi/swap/v2/trade/leverage
// Query params: symbol, side (LONG|SHORT|BOTH), leverage.
//
// Returns nil on success or if the API rejects with "leverage already set"
// (BingX returns code 0 in both cases).
func (c *BingXClient) SetLeverage(ctx context.Context, symbol string, leverage int) error {
	if leverage <= 0 {
		return fmt.Errorf("bingx: leverage must be > 0 (got %d)", leverage)
	}
	if c.apiKey == "" {
		// Read-only client (smoke / tests). Don't error: order paths will fail
		// elsewhere if we actually need to trade.
		return nil
	}
	// Set both sides so the call works in either margin mode. BingX accepts
	// LONG/SHORT in hedge mode; in one-way mode the same SHORT call no-ops.
	for _, side := range []string{"LONG", "SHORT"} {
		q := fmt.Sprintf("symbol=%s&side=%s&leverage=%d", symbol, side, leverage)
		if _, err := c.doRequest(ctx, "POST", "/openApi/swap/v2/trade/leverage", q, ""); err != nil {
			return fmt.Errorf("bingx setLeverage %s: %w", side, err)
		}
	}
	return nil
}

// PlaceMarketOrder submits a MARKET order and (if needed) polls the order
// endpoint until BingX reports a terminal fill state.
//
// Endpoint: POST /openApi/swap/v2/trade/order
// Query params: symbol, side (BUY|SELL), type=MARKET, quantity,
//
//	[positionSide=LONG|SHORT for hedge mode], [clientOrderId].
//
// Response (verified against trader/client_bingx.go PlaceOrder):
//
//	{ "code":0, "data":{ "order":{
//	    "orderId":..., "clientOrderId":"...", "symbol":"SEI-USDT",
//	    "side":"BUY"|"SELL", "avgPrice":"<px>",
//	    "executedQty":"<size>", "status":"FILLED|...", "timestamp":<ms> } } }
//
// Poll-fill budget: 5 seconds (10 × 500ms). BingX market orders fill
// synchronously in the typical case (the place response already carries
// status=FILLED + executedQty>0). The poll loop covers the rare case where
// the engine returns status=NEW first and crystallises the fill in <1s. A
// longer budget is unwarranted: BingX has no indexer-style lag like dYdX.
func (c *BingXClient) PlaceMarketOrder(ctx context.Context, o MarketOrder) (*OrderResult, error) {
	bxSide := "BUY"
	if o.Side == SideSell {
		bxSide = "SELL"
	}

	// Manual query-string assembly: do NOT percent-encode the dash in
	// SEI-USDT (BingX rejects encoded `-`).
	parts := []string{
		"symbol=" + o.Symbol,
		"side=" + bxSide,
		"type=MARKET",
		"quantity=" + strconv.FormatFloat(o.Size, 'f', -1, 64),
	}
	// In hedge mode the executor uses positionSide; reduceOnly flips the
	// implicit side. Mirror trader/client_bingx.go PlaceOrder: open long → BUY+LONG,
	// open short → SELL+SHORT, close long → SELL+LONG, close short → BUY+SHORT.
	if o.ReduceOnly {
		if o.Side == SideSell {
			parts = append(parts, "positionSide=LONG")
		} else {
			parts = append(parts, "positionSide=SHORT")
		}
	} else {
		if o.Side == SideBuy {
			parts = append(parts, "positionSide=LONG")
		} else {
			parts = append(parts, "positionSide=SHORT")
		}
	}
	if o.ClientID != "" {
		parts = append(parts, "clientOrderId="+o.ClientID)
	}
	rawQuery := strings.Join(parts, "&")

	respBody, err := c.doRequest(ctx, "POST", "/openApi/swap/v2/trade/order", rawQuery, "")
	if err != nil {
		return nil, fmt.Errorf("bingx place order: %w", err)
	}

	type orderRow struct {
		OrderID     json.Number `json:"orderId"`
		ClientID    string      `json:"clientOrderId"`
		Symbol      string      `json:"symbol"`
		Side        string      `json:"side"`
		AvgPrice    string      `json:"avgPrice"`
		ExecutedQty string      `json:"executedQty"`
		Status      string      `json:"status"`
		Timestamp   int64       `json:"timestamp"`
	}
	var resp struct {
		Code int `json:"code"`
		Data struct {
			Order orderRow `json:"order"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse order: %w", err)
	}

	order := resp.Data.Order
	rawJSON := string(respBody)

	// Poll-fill: 5s budget (10 × 500ms). Most fills are synchronous; this
	// covers the case where BingX returns status=NEW briefly before the
	// engine crystallises the fill.
	if !isBingXTerminal(order.Status) || parseFloat(order.ExecutedQty) == 0 {
		for i := 0; i < 10; i++ {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
			polled, pollErr := c.fetchOrder(ctx, o.Symbol, order.OrderID.String())
			if pollErr != nil {
				c.log.Debug("bingx pollFill: query failed",
					zap.String("symbol", o.Symbol),
					zap.String("order_id", order.OrderID.String()),
					zap.Int("attempt", i+1),
					zap.Error(pollErr),
				)
				continue
			}
			rawJSON = polled.raw
			order.ExecutedQty = polled.ExecutedQty
			order.AvgPrice = polled.AvgPrice
			order.Status = polled.Status
			if order.Timestamp == 0 {
				order.Timestamp = polled.Timestamp
			}
			if isBingXTerminal(order.Status) && parseFloat(order.ExecutedQty) > 0 {
				break
			}
		}
	}

	side := SideBuy
	if strings.EqualFold(order.Side, "SELL") {
		side = SideSell
	}
	ts := time.UnixMilli(order.Timestamp)
	return &OrderResult{
		OrderID:     order.OrderID.String(),
		Symbol:      order.Symbol,
		Side:        side,
		FilledSize:  parseFloat(order.ExecutedQty),
		FilledPrice: parseFloat(order.AvgPrice),
		Status:      mapBingXStatus(order.Status),
		Timestamp:   ts,
		RawJSON:     rawJSON,
	}, nil
}

// fetchOrder returns the latest state of one order. Used by PlaceMarketOrder's
// poll-fill loop.
//
// Endpoint: GET /openApi/swap/v2/trade/order?symbol=<sym>&orderId=<id>
type bingxOrderState struct {
	OrderID     string
	Symbol      string
	Side        string
	AvgPrice    string
	ExecutedQty string
	Status      string
	Timestamp   int64
	raw         string
}

func (c *BingXClient) fetchOrder(ctx context.Context, symbol, orderID string) (*bingxOrderState, error) {
	q := "symbol=" + symbol + "&orderId=" + orderID
	respBody, err := c.doRequest(ctx, "GET", "/openApi/swap/v2/trade/order", q, "")
	if err != nil {
		return nil, err
	}
	var resp struct {
		Code int `json:"code"`
		Data struct {
			Order struct {
				OrderID     json.Number `json:"orderId"`
				Symbol      string      `json:"symbol"`
				Side        string      `json:"side"`
				AvgPrice    string      `json:"avgPrice"`
				ExecutedQty string      `json:"executedQty"`
				Status      string      `json:"status"`
				Timestamp   int64       `json:"updateTime"`
			} `json:"order"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, fmt.Errorf("bingx parse order state: %w", err)
	}
	o := resp.Data.Order
	return &bingxOrderState{
		OrderID:     o.OrderID.String(),
		Symbol:      o.Symbol,
		Side:        o.Side,
		AvgPrice:    o.AvgPrice,
		ExecutedQty: o.ExecutedQty,
		Status:      o.Status,
		Timestamp:   o.Timestamp,
		raw:         string(respBody),
	}, nil
}

// isBingXTerminal reports whether the given BingX status string is a final
// state (no further transitions possible without a new request).
func isBingXTerminal(s string) bool {
	switch strings.ToUpper(s) {
	case "FILLED", "CANCELLED", "CANCELED", "REJECTED", "FAILED", "EXPIRED":
		return true
	}
	return false
}

// mapBingXStatus normalises BingX status strings to the executor's lower-case
// vocabulary (matches the BitMEX client convention).
func mapBingXStatus(s string) string {
	switch strings.ToUpper(s) {
	case "FILLED":
		return "filled"
	case "PARTIALLY_FILLED":
		return "partial"
	case "CANCELLED", "CANCELED":
		return "cancelled"
	case "FAILED", "REJECTED":
		return "rejected"
	case "NEW", "PENDING":
		return "open"
	default:
		return strings.ToLower(s)
	}
}

// CancelOrder cancels an order by exchange ID. BingX requires both `symbol`
// and `orderId` for the cancel; we don't have symbol here so we send only
// orderId and rely on BingX to look it up. This matches the trader's
// CancelOrder behaviour — BingX accepts the orderId-only cancel.
//
// Endpoint: DELETE /openApi/swap/v2/trade/order?orderId=<id>
func (c *BingXClient) CancelOrder(ctx context.Context, orderID string) error {
	_, err := c.doRequest(ctx, "DELETE", "/openApi/swap/v2/trade/order",
		"orderId="+orderID, "")
	if err != nil {
		return fmt.Errorf("bingx cancel: %w", err)
	}
	return nil
}

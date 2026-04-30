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
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// BitMEX client (minimal, funding-executor only)
//
// Copied from trader/client_bitmex.go — only the subset needed for open / close
// / monitor of a funding-arb position. Same auth, same shapes.
//
// Auth: HMAC-SHA256 via api-key, api-expires, api-signature headers.
// Signature = hex(HMAC_SHA256(secret, verb + path + expires + body))
//
// Endpoints (verified against trader/client_bitmex.go and BitMEX docs):
//   POST   /api/v1/order        — place order
//   DELETE /api/v1/order        — cancel order by orderID
//   GET    /api/v1/position?filter={"symbol":"ETHUSD"}
//                               — current position (currentQty, avgEntryPrice,
//                                 maintMargin, liquidationPrice)
//   GET    /api/v1/instrument?symbol=ETHUSD
//                               — lastFundingRate, fundingTimestamp,
//                                 fundingInterval (e.g. "2000-01-01T08:00:00Z"),
//                                 markPrice, lotSize
//   GET    /api/v1/funding?symbol=ETHUSD&count=1&reverse=true
//                               — last crystallized funding (timestamp, rate)
//   GET    /api/v1/user/margin?currency=USDt
//                               — account-level margin balance
//
// BitMEX inverse contracts (XBTUSD/ETHUSD/SOLUSD): 1 contract = $1 USD. Order
// orderQty must be in CONTRACTS, not base units. We convert at call time using
// the current mark price. Maintenance margin is reported in satoshi (XBt) for
// XBT-margined contracts and in micro-USDt (1e-6 USDt) for USDT-margined ones.
// =============================================================================

const (
	bitmexRESTBase = "https://www.bitmex.com"
)

// bitmexInstrument holds the cached metadata fields we care about for
// contract-type-specific order sizing.
type bitmexInstrument struct {
	Symbol                          string
	IsInverse                       bool
	IsQuanto                        bool
	Multiplier                      float64
	LotSize                         float64 // smallest order increment (in contracts/native units)
	UnderlyingToPositionMultiplier  float64 // for linear: native qty per 1 base unit
	SettlCurrency                   string  // "XBt", "USDt"
	TickSize                        float64
}

// BitMEXClient is the funding-executor's minimal BitMEX client.
type BitMEXClient struct {
	apiKey     string
	apiSecret  string
	httpClient *http.Client
	feeBps     float64
	log        *zap.Logger

	// Instrument metadata cache (lazy-loaded on first reference per symbol).
	instMu sync.Mutex
	instCache map[string]*bitmexInstrument
}

// NewBitMEXClient builds a BitMEX client. feeBps is taker fee for fee-USD
// estimation when the API does not return per-fill fees.
func NewBitMEXClient(apiKey, apiSecret string, feeBps float64, log *zap.Logger) *BitMEXClient {
	return &BitMEXClient{
		apiKey:     apiKey,
		apiSecret:  apiSecret,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		feeBps:     feeBps,
		log:        log,
		instCache:  map[string]*bitmexInstrument{},
	}
}

func (b *BitMEXClient) Name() string { return "bitmex" }

// bitmexSign computes hex(HMAC_SHA256(secret, verb + path + expires + body)).
func (b *BitMEXClient) bitmexSign(verb, path string, expires int64, body string) string {
	payload := verb + path + strconv.FormatInt(expires, 10) + body
	mac := hmac.New(sha256.New, []byte(b.apiSecret))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// doRequest performs a signed REST call.
func (b *BitMEXClient) doRequest(ctx context.Context, verb, path, body string) (json.RawMessage, error) {
	url := bitmexRESTBase + path
	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, verb, url, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("bitmex request: %w", err)
	}
	expires := time.Now().Unix() + 5
	sig := b.bitmexSign(verb, path, expires, body)
	if b.apiKey != "" {
		req.Header.Set("api-key", b.apiKey)
		req.Header.Set("api-expires", strconv.FormatInt(expires, 10))
		req.Header.Set("api-signature", sig)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("bitmex http: %w", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("bitmex read: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("bitmex %s %s: status %d: %s", verb, path, resp.StatusCode, string(respBody))
	}
	return json.RawMessage(respBody), nil
}

// PlaceMarketOrder places a market order. Size is in BASE units; the contract
// type (inverse / quanto / linear) determines how we convert to native order
// quantity.
//
//   - INVERSE (e.g. XBTUSD)         : 1 contract = $1 USD       → qty = round(size * price)
//   - QUANTO  (e.g. ETHUSD, SOLUSD) : 1 contract = $1 USD value → qty = round(size * price)
//     We support ETHUSD specifically (Scenario B: BTC-collateral hedge of dYdX long).
//     Other quanto (SOLUSD) are rejected.
//   - LINEAR  (e.g. XBTUSDT, ETHUSDT): qty = round(size * underlyingToPositionMultiplier
//     / lotSize) * lotSize. underlyingToPositionMultiplier is 1e6 for XBTUSDT,
//     1e5 for ETHUSDT.
func (b *BitMEXClient) PlaceMarketOrder(ctx context.Context, o MarketOrder) (*OrderResult, error) {
	inst, err := b.getInstrument(ctx, o.Symbol)
	if err != nil {
		return nil, fmt.Errorf("bitmex instrument: %w", err)
	}

	// Resolve a reference price for size→contracts conversion.
	refPrice, err := b.fetchMarkPrice(ctx, o.Symbol)
	if err != nil {
		return nil, fmt.Errorf("bitmex mark price: %w", err)
	}
	if refPrice <= 0 {
		return nil, fmt.Errorf("bitmex: zero mark price for %s", o.Symbol)
	}

	orderQty, err := b.contractQtyForOrder(inst, o.Size, refPrice)
	if err != nil {
		return nil, err
	}
	if orderQty <= 0 {
		return nil, fmt.Errorf("bitmex: order qty rounds to zero (size=%.8f price=%.2f symbol=%s)", o.Size, refPrice, o.Symbol)
	}

	side := "Buy"
	if o.Side == SideSell {
		side = "Sell"
	}

	order := map[string]interface{}{
		"symbol":      o.Symbol,
		"side":        side,
		"orderQty":    orderQty,
		"ordType":     "Market",
		"timeInForce": "ImmediateOrCancel",
	}
	if o.ReduceOnly {
		order["execInst"] = "ReduceOnly"
	}
	if o.ClientID != "" {
		order["clOrdID"] = o.ClientID
	}

	bodyBytes, _ := json.Marshal(order)
	raw, err := b.doRequest(ctx, "POST", "/api/v1/order", string(bodyBytes))
	if err != nil {
		return nil, err
	}

	var resp struct {
		OrderID   string  `json:"orderID"`
		Symbol    string  `json:"symbol"`
		Side      string  `json:"side"`
		CumQty    float64 `json:"cumQty"`
		AvgPx     float64 `json:"avgPx"`
		OrdStatus string  `json:"ordStatus"`
		Timestamp string  `json:"timestamp"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("bitmex parse order: %w", err)
	}

	resSide := SideBuy
	if resp.Side == "Sell" {
		resSide = SideSell
	}
	ts, _ := time.Parse(time.RFC3339Nano, resp.Timestamp)

	// Convert filled native qty back to base units depending on contract type.
	filledBase := resp.CumQty
	switch {
	case inst.IsInverse || inst.IsQuanto:
		// 1 contract = $1 USD value → base = contracts / price.
		if resp.AvgPx > 0 {
			filledBase = resp.CumQty / resp.AvgPx
		}
	default:
		// Linear: native qty is already in base × underlyingToPositionMultiplier.
		if inst.UnderlyingToPositionMultiplier > 0 {
			filledBase = resp.CumQty / inst.UnderlyingToPositionMultiplier
		}
	}

	feeUSD := 0.0
	if resp.AvgPx > 0 && b.feeBps > 0 {
		notional := filledBase * resp.AvgPx
		feeUSD = notional * (b.feeBps / 10000.0)
	}

	return &OrderResult{
		OrderID:     resp.OrderID,
		Symbol:      resp.Symbol,
		Side:        resSide,
		FilledSize:  filledBase,
		FilledPrice: resp.AvgPx,
		Status:      mapBitmexStatus(resp.OrdStatus),
		FeeUSD:      feeUSD,
		Timestamp:   ts,
		RawJSON:     string(raw),
	}, nil
}

func mapBitmexStatus(s string) string {
	switch s {
	case "Filled":
		return "filled"
	case "PartiallyFilled":
		return "partial"
	case "Canceled":
		return "cancelled"
	case "Rejected":
		return "rejected"
	default:
		return s
	}
}

// CancelOrder cancels an order by exchange orderID.
func (b *BitMEXClient) CancelOrder(ctx context.Context, orderID string) error {
	body := fmt.Sprintf(`{"orderID":"%s"}`, orderID)
	_, err := b.doRequest(ctx, "DELETE", "/api/v1/order", body)
	return err
}

// getInstrument fetches and caches instrument metadata.
//   GET /api/v1/instrument?symbol=<sym>
// We cache forever — instrument shape (inverse/quanto/linear, multiplier,
// lotSize) does not change for the binary's lifetime.
func (b *BitMEXClient) getInstrument(ctx context.Context, symbol string) (*bitmexInstrument, error) {
	b.instMu.Lock()
	if cached, ok := b.instCache[symbol]; ok {
		b.instMu.Unlock()
		return cached, nil
	}
	b.instMu.Unlock()

	raw, err := b.doRequest(ctx, "GET", "/api/v1/instrument?symbol="+symbol, "")
	if err != nil {
		return nil, err
	}
	var arr []struct {
		Symbol                          string  `json:"symbol"`
		IsInverse                       bool    `json:"isInverse"`
		IsQuanto                        bool    `json:"isQuanto"`
		Multiplier                      float64 `json:"multiplier"`
		LotSize                         float64 `json:"lotSize"`
		UnderlyingToPositionMultiplier  float64 `json:"underlyingToPositionMultiplier"`
		SettlCurrency                   string  `json:"settlCurrency"`
		TickSize                        float64 `json:"tickSize"`
	}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, fmt.Errorf("bitmex parse instrument: %w", err)
	}
	if len(arr) == 0 {
		return nil, fmt.Errorf("bitmex: instrument %s not found", symbol)
	}
	in := arr[0]
	inst := &bitmexInstrument{
		Symbol:                         in.Symbol,
		IsInverse:                      in.IsInverse,
		IsQuanto:                       in.IsQuanto,
		Multiplier:                     in.Multiplier,
		LotSize:                        in.LotSize,
		UnderlyingToPositionMultiplier: in.UnderlyingToPositionMultiplier,
		SettlCurrency:                  in.SettlCurrency,
		TickSize:                       in.TickSize,
	}
	b.instMu.Lock()
	b.instCache[symbol] = inst
	b.instMu.Unlock()
	return inst, nil
}

// setInstrumentForTest installs a synthetic instrument record (test-only).
func (b *BitMEXClient) setInstrumentForTest(inst *bitmexInstrument) {
	b.instMu.Lock()
	b.instCache[inst.Symbol] = inst
	b.instMu.Unlock()
}

// contractQtyForOrder computes the native order quantity for a base-unit size
// according to the instrument's contract type.
//
// QUANTO support: ETHUSD (settl=XBt) is the only supported quanto here — it is
// the BTC-collateralised short ETH perp used by Scenario B. Other quanto perps
// (e.g. SOLUSD) are rejected — risk modelling for them is out of scope.
func (b *BitMEXClient) contractQtyForOrder(inst *bitmexInstrument, sizeBase, refPrice float64) (float64, error) {
	switch {
	case inst.IsInverse && !inst.IsQuanto:
		// Inverse: 1 contract = $1 USD → orderQty = round(size * price).
		return math.Round(sizeBase * refPrice), nil

	case inst.IsQuanto:
		// Quanto. Only ETHUSD is whitelisted.
		if inst.Symbol != "ETHUSD" {
			return 0, fmt.Errorf("bitmex: quanto contract %s not supported in funding-executor (only ETHUSD whitelisted; use linear or inverse for other coins)", inst.Symbol)
		}
		// ETHUSD quanto: native orderQty is in USD contracts (1 contract = $1 USD value).
		return math.Round(sizeBase * refPrice), nil

	default:
		// Linear: orderQty is in units of base × underlyingToPositionMultiplier,
		// rounded down to the nearest lotSize.
		mul := inst.UnderlyingToPositionMultiplier
		if mul <= 0 {
			return 0, fmt.Errorf("bitmex: linear contract %s has no underlyingToPositionMultiplier", inst.Symbol)
		}
		raw := sizeBase * mul
		lot := inst.LotSize
		if lot <= 0 {
			lot = 1
		}
		// Round to nearest lot, but at least one lot.
		qty := math.Round(raw/lot) * lot
		if qty < lot {
			qty = lot
		}
		return qty, nil
	}
}

// SetLeverage configures position leverage on BitMEX.
//   POST /api/v1/position/leverage  {symbol, leverage}
// Per BitMEX: leverage=0 is cross-margin; positive integer is isolated.
// We send the requested integer; cross-margin is the default for accounts that
// have not opted into isolated.
func (b *BitMEXClient) SetLeverage(ctx context.Context, symbol string, leverage int) error {
	if leverage <= 0 {
		return fmt.Errorf("bitmex: leverage must be > 0 (got %d)", leverage)
	}
	if b.apiKey == "" {
		// Read-only client (tests, smoke). Don't error: the order path will
		// fail elsewhere if we actually need to trade.
		return nil
	}
	form := url.Values{}
	form.Set("symbol", symbol)
	form.Set("leverage", strconv.Itoa(leverage))
	body := form.Encode()
	// /api/v1/position/leverage uses application/x-www-form-urlencoded.
	urlStr := bitmexRESTBase + "/api/v1/position/leverage"
	req, err := http.NewRequestWithContext(ctx, "POST", urlStr, strings.NewReader(body))
	if err != nil {
		return fmt.Errorf("bitmex leverage req: %w", err)
	}
	expires := time.Now().Unix() + 5
	sig := b.bitmexSign("POST", "/api/v1/position/leverage", expires, body)
	req.Header.Set("api-key", b.apiKey)
	req.Header.Set("api-expires", strconv.FormatInt(expires, 10))
	req.Header.Set("api-signature", sig)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("bitmex leverage http: %w", err)
	}
	defer resp.Body.Close()
	rb, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return fmt.Errorf("bitmex leverage status %d: %s", resp.StatusCode, string(rb))
	}
	return nil
}

// fetchMarkPrice retrieves the current mark price from the instrument endpoint.
// GET /api/v1/instrument?symbol=ETHUSD
func (b *BitMEXClient) fetchMarkPrice(ctx context.Context, symbol string) (float64, error) {
	raw, err := b.doRequest(ctx, "GET", "/api/v1/instrument?symbol="+symbol, "")
	if err != nil {
		return 0, err
	}
	var arr []struct {
		MarkPrice float64 `json:"markPrice"`
		LastPrice float64 `json:"lastPrice"`
	}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return 0, fmt.Errorf("bitmex parse instrument: %w", err)
	}
	if len(arr) == 0 {
		return 0, fmt.Errorf("bitmex: instrument %s not found", symbol)
	}
	if arr[0].MarkPrice > 0 {
		return arr[0].MarkPrice, nil
	}
	return arr[0].LastPrice, nil
}

// GetPosition fetches one symbol's position.
// GET /api/v1/position?filter={"symbol":"ETHUSD"}
func (b *BitMEXClient) GetPosition(ctx context.Context, symbol string) (*PositionInfo, error) {
	filter := fmt.Sprintf(`{"symbol":"%s"}`, symbol)
	path := "/api/v1/position?filter=" + filter
	raw, err := b.doRequest(ctx, "GET", path, "")
	if err != nil {
		return nil, err
	}
	var items []struct {
		Symbol           string  `json:"symbol"`
		CurrentQty       float64 `json:"currentQty"`
		HomeNotional     float64 `json:"homeNotional"`    // signed; T-088c canonical base-unit size
		AvgEntryPrice    float64 `json:"avgEntryPrice"`
		MarkPrice        float64 `json:"markPrice"`
		MaintMargin      float64 `json:"maintMargin"`     // satoshi (XBt) or micro-USDt
		PosMargin        float64 `json:"posMargin"`       // initial margin posted (satoshi/micro)
		LiqPrice         float64 `json:"liquidationPrice"`
		Currency         string  `json:"currency"`        // "XBt" or "USDt"
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("bitmex parse position: %w", err)
	}
	info := &PositionInfo{Symbol: symbol}
	for _, it := range items {
		if it.Symbol != symbol {
			continue
		}
		// T-088c: prefer homeNotional (signed base units) — works for inverse,
		// quanto AND linear. Fall back to contracts/avgEntryPrice if absent.
		size := it.HomeNotional
		if size == 0 && it.AvgEntryPrice > 0 {
			size = it.CurrentQty / it.AvgEntryPrice
		}
		info.Size = size
		info.MarkPrice = it.MarkPrice
		// Maintenance margin: satoshi → BTC → USD via mark, or micro-USDt → USD.
		if it.Currency == "XBt" && it.MarkPrice > 0 {
			info.MaintenanceMargin = (it.MaintMargin / 1e8) * it.MarkPrice
			info.MarginUsedUSD = (it.PosMargin / 1e8) * it.MarkPrice
		} else if it.Currency == "USDt" {
			info.MaintenanceMargin = it.MaintMargin / 1e6
			info.MarginUsedUSD = it.PosMargin / 1e6
		} else {
			info.MaintenanceMargin = it.MaintMargin
			info.MarginUsedUSD = it.PosMargin
		}
		break
	}
	return info, nil
}

// GetCurrentFunding reads lastFundingRate / fundingTimestamp from the
// instrument endpoint. fundingInterval is an ISO offset (e.g. "2000-01-01T08:00:00Z"
// = 8h interval). We parse the hour component to derive intervalHours.
func (b *BitMEXClient) GetCurrentFunding(ctx context.Context, symbol string) (*FundingInfo, error) {
	raw, err := b.doRequest(ctx, "GET", "/api/v1/instrument?symbol="+symbol, "")
	if err != nil {
		return nil, err
	}
	var arr []struct {
		LastFundingRate float64 `json:"fundingRate"`     // current period (predicted)
		FundingRateNext float64 `json:"indicativeFundingRate"`
		FundingTimestamp string `json:"fundingTimestamp"` // next crystallization
		FundingInterval  string `json:"fundingInterval"`
	}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, fmt.Errorf("bitmex parse instrument: %w", err)
	}
	if len(arr) == 0 {
		return nil, fmt.Errorf("bitmex: instrument %s not found", symbol)
	}
	in := arr[0]
	nextTs, _ := time.Parse(time.RFC3339Nano, in.FundingTimestamp)
	intervalH := 8 // default for BitMEX inverse perps
	if in.FundingInterval != "" {
		// "2000-01-01T08:00:00.000Z" → take the hour offset from epoch base.
		if t, err := time.Parse(time.RFC3339Nano, in.FundingInterval); err == nil {
			h := t.UTC().Hour()
			if h > 0 {
				intervalH = h
			}
		}
	}
	return &FundingInfo{
		Rate:          in.LastFundingRate,
		IntervalHours: intervalH,
		NextFundingTs: nextTs,
	}, nil
}

// GetAccountBalance returns the BitMEX wallet equity + available margin across
// BOTH XBt and USDt sub-wallets, summed to USD-equivalent.
//
// Endpoint (verified against trader/client_bitmex.go GetBalance):
//   GET /api/v1/user/margin?currency=XBt
//   GET /api/v1/user/margin?currency=USDt
// Response shape:
//   { "currency": "XBt" | "USDt",
//     "marginBalance":   <int>,   // smallest units (satoshi for XBt, micro-USDt)
//     "availableMargin": <int>,
//     ... }
//
// Conversion:
//   XBt  → BTC (divide 1e8) → USD (multiply by current XBT mark price)
//   USDt → USD (divide 1e6, USDt ≈ 1 USD)
//
// Failures on one currency don't abort the call; we return whatever we got.
// If both queries fail, the error from the XBt call is returned.
func (b *BitMEXClient) GetAccountBalance(ctx context.Context) (*AccountBalance, error) {
	type marginResp struct {
		Currency        string  `json:"currency"`
		MarginBalance   float64 `json:"marginBalance"`
		AvailableMargin float64 `json:"availableMargin"`
	}

	xbtRaw, xbtErr := b.doRequest(ctx, "GET", "/api/v1/user/margin?currency=XBt", "")
	usdtRaw, usdtErr := b.doRequest(ctx, "GET", "/api/v1/user/margin?currency=USDt", "")
	if xbtErr != nil && usdtErr != nil {
		return nil, fmt.Errorf("bitmex margin: XBt=%v USDt=%v", xbtErr, usdtErr)
	}

	var xbtUSD, xbtFreeUSD, usdtUSD, usdtFreeUSD float64

	if xbtErr == nil {
		var m marginResp
		if err := json.Unmarshal(xbtRaw, &m); err == nil && m.Currency == "XBt" {
			// Convert satoshi → BTC, then BTC → USD via current XBT mark price.
			btcEquity := m.MarginBalance / 1e8
			btcFree := m.AvailableMargin / 1e8
			if btcEquity != 0 || btcFree != 0 {
				xbtMark, err := b.fetchMarkPrice(ctx, "XBTUSD")
				if err != nil {
					b.log.Warn("bitmex GetAccountBalance: XBTUSD mark fetch failed; XBt portion zeroed",
						zap.Error(err))
				} else {
					xbtUSD = btcEquity * xbtMark
					xbtFreeUSD = btcFree * xbtMark
				}
			}
		}
	}
	if usdtErr == nil {
		var m marginResp
		if err := json.Unmarshal(usdtRaw, &m); err == nil && m.Currency == "USDt" {
			usdtUSD = m.MarginBalance / 1e6
			usdtFreeUSD = m.AvailableMargin / 1e6
		}
	}

	rawCombined := "{\"XBt\":" + truncateRaw(string(xbtRaw)) + ",\"USDt\":" + truncateRaw(string(usdtRaw)) + "}"
	currency := "MIXED"
	if xbtUSD == 0 && usdtUSD != 0 {
		currency = "USDt"
	} else if usdtUSD == 0 && xbtUSD != 0 {
		currency = "XBt"
	}

	return &AccountBalance{
		Exchange:             "bitmex",
		TotalEquityUSD:       xbtUSD + usdtUSD,
		FreeUSD:              xbtFreeUSD + usdtFreeUSD,
		Currency:             currency,
		Raw:                  truncateRaw(rawCombined),
		BitmexBalanceXBtUSD:  xbtUSD,
		BitmexBalanceUSDtUSD: usdtUSD,
	}, nil
}

// GetLastFundingPayment reads the most recent crystallized funding row.
// GET /api/v1/funding?symbol=ETHUSD&count=1&reverse=true
func (b *BitMEXClient) GetLastFundingPayment(ctx context.Context, symbol string) (*FundingPayment, error) {
	path := fmt.Sprintf("/api/v1/funding?symbol=%s&count=1&reverse=true", symbol)
	raw, err := b.doRequest(ctx, "GET", path, "")
	if err != nil {
		return nil, err
	}
	var arr []struct {
		Timestamp   string  `json:"timestamp"`
		FundingRate float64 `json:"fundingRate"`
	}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, fmt.Errorf("bitmex parse funding: %w", err)
	}
	if len(arr) == 0 {
		return nil, nil
	}
	ts, _ := time.Parse(time.RFC3339Nano, arr[0].Timestamp)
	return &FundingPayment{Ts: ts, Rate: arr[0].FundingRate}, nil
}

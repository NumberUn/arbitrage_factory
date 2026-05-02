package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// dYdX v4 client (minimal, funding-executor only)
//
// Copied from trader/client_dydx.go — only the subset needed for open / close /
// monitor of one funding-arb position. Code duplication is acceptable for the
// MVP per CLAUDE.md §2 / task constraints.
//
// Endpoints (verified against trader/client_dydx.go and dYdX docs):
//   GET  https://indexer.dydx.trade/v4/perpetualMarkets?ticker=ETH-USD
//        → tickSize, stepSize, oraclePrice, nextFundingRate, nextFundingAt
//   GET  https://indexer.dydx.trade/v4/perpetualPositions?address=...&subaccountNumber=N
//        → market, side ("LONG"/"SHORT"), size, entryPrice, unrealizedPnl
//   GET  https://indexer.dydx.trade/v4/historicalFunding/<market>?limit=1
//        → list of {ticker, rate, price, effectiveAt, effectiveAtHeight}
//   GET  https://indexer.dydx.trade/v4/addresses/<addr>/subaccountNumber/<n>
//        → subaccount equity, freeCollateral
//   GET  https://indexer.dydx.trade/v4/fills?address=...&subaccountNumber=N&market=ETH-USD
//        → list of fills (size, price, fee, createdAt)
//
// Order placement uses the local order-relay sidecar (trader/dydx-relay) which
// signs Cosmos transactions. The relay exposes:
//   POST {relay}/order   { market, side, type, size, price, time_in_force,
//                          reduce_only, client_id, address, subaccount }
//   DELETE {relay}/order { order_id, address, subaccount, market }
// =============================================================================

// dydxIndexerREST is a var (not const) so tests can point it at httptest.Server.
var dydxIndexerREST = "https://indexer.dydx.trade/v4"

// DYDXClient is the funding-executor's minimal dYdX client.
type DYDXClient struct {
	address       string
	subaccount    int
	orderRelayURL string
	httpClient    *http.Client
	log           *zap.Logger
	orderMarkets  sync.Map // orderID → market ticker (for cancel)
}

// NewDYDXClient builds a dYdX client. address is required; orderRelayURL is
// required for placing/cancelling orders.
func NewDYDXClient(address string, subaccount int, orderRelayURL string, log *zap.Logger) *DYDXClient {
	return &DYDXClient{
		address:       address,
		subaccount:    subaccount,
		orderRelayURL: orderRelayURL,
		// T-115: 45s timeout to accommodate dYdX V4 chain confirmation (10-15s
		// typical for SHORT_TERM IOC) plus relay/HTTP overhead. Old 10s budget
		// fired BEFORE chain confirmed → executor declared "dYdX leg failed" →
		// asymmetric fill → BitMEX safety-net flatten while dYdX position was
		// actually about to fill 2-5s later. This produced 10 consecutive naked
		// longs over 24h (T-114 root cause analysis).
		httpClient: &http.Client{Timeout: 45 * time.Second},
		log:           log,
	}
}

func (d *DYDXClient) Name() string { return "dydx" }

// indexerGet performs a REST GET against the dYdX indexer.
func (d *DYDXClient) indexerGet(ctx context.Context, path string) (json.RawMessage, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", dydxIndexerREST+path, nil)
	if err != nil {
		return nil, fmt.Errorf("dydx request: %w", err)
	}
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("dydx http: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("dydx read: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("dydx GET %s: status %d: %s", path, resp.StatusCode, string(body))
	}
	return json.RawMessage(body), nil
}

// PlaceMarketOrder relays a market order through the order-relay sidecar.
// Mirror of trader/client_dydx.go PlaceOrder (market path).
func (d *DYDXClient) PlaceMarketOrder(ctx context.Context, o MarketOrder) (*OrderResult, error) {
	if d.orderRelayURL == "" {
		return nil, fmt.Errorf("dydx: order relay URL not configured")
	}

	side := "BUY"
	if o.Side == SideSell {
		side = "SELL"
	}

	relayReq := map[string]interface{}{
		"market":        o.Symbol,
		"side":          side,
		"type":          "MARKET",
		"size":          o.Size,
		"time_in_force": "IOC",
		"reduce_only":   o.ReduceOnly,
		"client_id":     o.ClientID,
		"address":       d.address,
		"subaccount":    d.subaccount,
	}
	bodyBytes, _ := json.Marshal(relayReq)

	httpReq, err := http.NewRequestWithContext(ctx, "POST", d.orderRelayURL+"/order", strings.NewReader(string(bodyBytes)))
	if err != nil {
		return nil, fmt.Errorf("dydx relay request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := d.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("dydx relay http: %w", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("dydx relay read: %w", err)
	}
	if resp.StatusCode >= 400 {
		// T-103 diagnostic: log the full relay error as a distinct line so it's
		// not buried inside the asymmetric-fill safety-net error wrapper. We
		// were getting silent failures because openPosition swallows leg
		// errors into longRes.err and only the wrapper string ("asymmetric
		// fill — safety net engaged") was hitting Telegram / log greps.
		d.log.Error("dydx relay: order rejected",
			zap.Int("status", resp.StatusCode),
			zap.String("market", o.Symbol),
			zap.String("side", string(o.Side)),
			zap.Float64("size", o.Size),
			zap.String("body", string(respBody)),
		)
		return nil, fmt.Errorf("dydx relay: status %d: %s", resp.StatusCode, string(respBody))
	}

	// T-120: parse only the fields we strictly need. The relay returns a few
	// extras (clob_pair_id, order_flags, tx_hash, raw, caller_client_id) whose
	// types have shifted between SDK builds (string vs int, struct vs string,
	// etc). Go's default unmarshal silently ignores absent fields, but if a
	// field IS present in the struct with the wrong type the whole parse fails
	// — which previously produced 339 ms "asymmetric fill" cascades. Keeping
	// this struct minimal is the simplest belt-and-suspenders defence.
	var parsed struct {
		OrderID     string  `json:"order_id"`
		ClientID    string  `json:"client_id"` // relay-generated on-chain clientId
		FilledSize  float64 `json:"filled_size"`
		FilledPrice float64 `json:"filled_price"`
		Status      string  `json:"status"`
		Fee         float64 `json:"fee"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, fmt.Errorf("dydx relay parse: %w", err)
	}
	if parsed.OrderID == "" && parsed.FilledSize == 0 {
		return nil, fmt.Errorf("dydx relay: empty response: %s", string(respBody))
	}

	// Relay reports "submitted" for short-term orders; poll fills endpoint and
	// filter strictly by relay-issued clientId (T-101). Recency-only matching
	// is unsafe — any concurrent open/close on the same address+market would
	// be mis-attributed and corrupt leg sizes / entry prices.
	//
	// T-112: budget extended from 3s (6 × 500ms) to 30s (30 × 1000ms). Empirical
	// observation: dYdX V4 chain matches IOC orders within 1-2s, but the indexer
	// REST surface (where pollFill reads) typically lags 5-15s and occasionally
	// up to 25s under load. Old 3s budget caused executor to falsely conclude
	// "dYdX no fill" → asymmetric → BitMEX flatten by safety net, while dYdX
	// position was actually open (visible in user's UI with $0.06-$0.66 close
	// losses on subsequent unwinds). 30s window covers indexer lag with margin
	// while still bounded enough to not block the executor goroutine.
	if parsed.FilledSize == 0 && parsed.Status == "submitted" {
		expectedCID := parsed.ClientID
		if expectedCID == "" {
			// Fallback: pre-T-101 relay returned the on-chain id as order_id.
			expectedCID = parsed.OrderID
		}
		var lastErr error
		for i := 0; i < 30; i++ {
			time.Sleep(1 * time.Second)
			// T-120: clobPairID is no longer parsed from the relay response (see
			// T-120 note above). Pass nil — pollFill matches by clientId, the
			// clobPairId check was belt-and-suspenders only.
			size, price, fee, err := d.pollFill(ctx, o.Symbol, expectedCID, nil)
			if err != nil {
				lastErr = err
				continue
			}
			if size > 0 {
				parsed.FilledSize = size
				parsed.FilledPrice = price
				parsed.Fee = fee
				parsed.Status = "filled"
				lastErr = nil
				d.log.Info("dydx pollFill: matched",
					zap.String("client_id", expectedCID),
					zap.String("market", o.Symbol),
					zap.Float64("size", size),
					zap.Int("attempts", i+1),
				)
				break
			}
		}
		if parsed.FilledSize == 0 {
			d.log.Warn("dydx pollFill: no matching fill within 30s budget",
				zap.String("client_id", expectedCID),
				zap.String("market", o.Symbol),
				zap.NamedError("last_poll_err", lastErr),
			)
		}
	}

	d.orderMarkets.Store(parsed.OrderID, o.Symbol)

	return &OrderResult{
		OrderID:     parsed.OrderID,
		Symbol:      o.Symbol,
		Side:        o.Side,
		FilledSize:  parsed.FilledSize,
		FilledPrice: parsed.FilledPrice,
		Status:      parsed.Status,
		FeeUSD:      parsed.Fee,
		Timestamp:   time.Now(),
		RawJSON:     string(respBody),
	}, nil
}

// pollFill checks the fills endpoint for the fill matching the given clientID
// on the given market. Returns (size, price, fee, error).
//
// T-101: filtering by clientId (and optionally clobPairId) is mandatory.
// Recency-only matching mis-attributes concurrent open/close pairs and any
// other recent activity on the same address+market, corrupting leg sizes and
// entry prices. expectedClientID is the relay-issued on-chain clientId.
// expectedClobPairID is an optional belt-and-suspenders sanity check; pass nil
// to skip.
//
// Aggregates size across multiple matching fills (a single market order can
// produce several partial fills against different makers). Average price is
// size-weighted; fee is summed.
func (d *DYDXClient) pollFill(ctx context.Context, market string, expectedClientID string, expectedClobPairID *int) (float64, float64, float64, error) {
	if expectedClientID == "" {
		return 0, 0, 0, fmt.Errorf("dydx pollFill: expectedClientID is required (T-101)")
	}
	path := fmt.Sprintf("/fills?address=%s&subaccountNumber=%d&market=%s&marketType=PERPETUAL&limit=20", d.address, d.subaccount, market)
	raw, err := d.indexerGet(ctx, path)
	if err != nil {
		return 0, 0, 0, err
	}
	var resp struct {
		Fills []struct {
			Size       string      `json:"size"`
			Price      string      `json:"price"`
			Fee        string      `json:"fee"`
			CreatedAt  string      `json:"createdAt"`
			ClientID   string      `json:"clientId"`
			OrderID    string      `json:"orderId"`
			ClobPairID json.Number `json:"clobPairId"`
		} `json:"fills"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return 0, 0, 0, fmt.Errorf("dydx parse fills: %w", err)
	}
	if len(resp.Fills) == 0 {
		return 0, 0, 0, nil
	}
	var totalSize, weightedPx, totalFee float64
	for _, f := range resp.Fills {
		// Match by clientId; fall back to orderId since for short-term orders
		// dYdX uses the clientId as the on-chain order id (and the relay
		// returns it in order_id).
		if f.ClientID != expectedClientID && f.OrderID != expectedClientID {
			continue
		}
		if expectedClobPairID != nil && f.ClobPairID.String() != "" {
			cp, err := f.ClobPairID.Int64()
			if err == nil && int(cp) != *expectedClobPairID {
				continue // belt-and-suspenders: clobPairId mismatch
			}
		}
		size := parseFloat(f.Size)
		price := parseFloat(f.Price)
		totalSize += size
		weightedPx += size * price
		totalFee += parseFloat(f.Fee)
	}
	if totalSize == 0 {
		return 0, 0, 0, nil // no matching fill yet (indexer may lag)
	}
	avgPx := weightedPx / totalSize
	return totalSize, avgPx, totalFee, nil
}

// CancelOrder cancels via the order-relay sidecar.
func (d *DYDXClient) CancelOrder(ctx context.Context, orderID string) error {
	if d.orderRelayURL == "" {
		return fmt.Errorf("dydx: order relay URL not configured")
	}
	market := ""
	if m, ok := d.orderMarkets.Load(orderID); ok {
		market = m.(string)
		d.orderMarkets.Delete(orderID)
	}
	body := fmt.Sprintf(`{"order_id":"%s","address":"%s","subaccount":%d,"market":"%s"}`,
		orderID, d.address, d.subaccount, market)
	httpReq, err := http.NewRequestWithContext(ctx, "DELETE", d.orderRelayURL+"/order", strings.NewReader(body))
	if err != nil {
		return fmt.Errorf("dydx relay cancel: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := d.httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("dydx relay http: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("dydx cancel: status %d: %s", resp.StatusCode, string(respBody))
	}
	return nil
}

// GetPosition fetches the current perpetual position for the given market.
// Endpoint: GET /v4/perpetualPositions?address=...&subaccountNumber=N
//
// Margin info comes from the subaccount endpoint:
//   GET /v4/addresses/<addr>/subaccountNumber/<n>
// dYdX does not surface a per-position maintenance margin in the indexer; we
// approximate by using the subaccount-wide marginRequirement / equity. For the
// monitor's margin-breach check we use marginUsed / maintenanceMargin.
func (d *DYDXClient) GetPosition(ctx context.Context, symbol string) (*PositionInfo, error) {
	posPath := fmt.Sprintf("/perpetualPositions?address=%s&subaccountNumber=%d&status=OPEN", d.address, d.subaccount)
	raw, err := d.indexerGet(ctx, posPath)
	if err != nil {
		return nil, err
	}
	var posResp struct {
		Positions []struct {
			Market      string `json:"market"`
			Side        string `json:"side"`
			Size        string `json:"size"`
			EntryPrice  string `json:"entryPrice"`
			MaxSize     string `json:"maxSize"`
			SumOpen     string `json:"sumOpen"`
			SumClose    string `json:"sumClose"`
			NetFunding  string `json:"netFunding"`
			RealizedPnl string `json:"realizedPnl"`
		} `json:"positions"`
	}
	if err := json.Unmarshal(raw, &posResp); err != nil {
		return nil, fmt.Errorf("dydx parse positions: %w", err)
	}

	info := &PositionInfo{Symbol: symbol}
	for _, p := range posResp.Positions {
		if p.Market != symbol {
			continue
		}
		size := parseFloat(p.Size)
		if p.Side == "SHORT" && size > 0 {
			size = -size
		}
		info.Size = size
		break
	}

	// Fetch mark price from perpetualMarkets (oraclePrice).
	mktRaw, err := d.indexerGet(ctx, "/perpetualMarkets?ticker="+symbol)
	if err == nil {
		var mktResp struct {
			Markets map[string]struct {
				OraclePrice                 string `json:"oraclePrice"`
				InitialMarginFraction       string `json:"initialMarginFraction"`
				MaintenanceMarginFraction   string `json:"maintenanceMarginFraction"`
			} `json:"markets"`
		}
		if json.Unmarshal(mktRaw, &mktResp) == nil {
			if m, ok := mktResp.Markets[symbol]; ok {
				info.MarkPrice = parseFloat(m.OraclePrice)
				notional := absFloat(info.Size) * info.MarkPrice
				maintFrac := parseFloat(m.MaintenanceMarginFraction)
				info.MaintenanceMargin = notional * maintFrac
			}
		}
	}

	// Fetch subaccount margin from /v4/addresses/<addr>/subaccountNumber/<n>.
	subPath := fmt.Sprintf("/addresses/%s/subaccountNumber/%d", d.address, d.subaccount)
	subRaw, err := d.indexerGet(ctx, subPath)
	if err == nil {
		var subResp struct {
			Subaccount struct {
				Equity            string `json:"equity"`
				FreeCollateral    string `json:"freeCollateral"`
				MarginEnabled     bool   `json:"marginEnabled"`
				QuoteBalance      string `json:"quoteBalance"`
			} `json:"subaccount"`
		}
		if json.Unmarshal(subRaw, &subResp) == nil {
			equity := parseFloat(subResp.Subaccount.Equity)
			free := parseFloat(subResp.Subaccount.FreeCollateral)
			info.MarginUsedUSD = equity - free
		}
	}

	return info, nil
}

// GetCurrentFunding fetches the live funding rate from /v4/perpetualMarkets.
// dYdX has hourly funding (interval=1h). nextFundingRate is the predicted rate
// for the next period; we use that as the current "live" rate. nextFundingAt
// is the next crystallization timestamp.
func (d *DYDXClient) GetCurrentFunding(ctx context.Context, symbol string) (*FundingInfo, error) {
	raw, err := d.indexerGet(ctx, "/perpetualMarkets?ticker="+symbol)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Markets map[string]struct {
			NextFundingRate string `json:"nextFundingRate"`
			NextFundingAt   string `json:"nextFundingAt"`
		} `json:"markets"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("dydx parse perpetualMarkets: %w", err)
	}
	m, ok := resp.Markets[symbol]
	if !ok {
		return nil, fmt.Errorf("dydx: market %s not found", symbol)
	}
	nextTs, _ := time.Parse(time.RFC3339Nano, m.NextFundingAt)
	return &FundingInfo{
		Rate:          parseFloat(m.NextFundingRate),
		IntervalHours: 1, // dYdX v4: hourly funding
		NextFundingTs: nextTs,
	}, nil
}

// GetLastFundingPayment reads the most recent crystallized funding entry from
// /v4/historicalFunding/<market>?limit=1.
// Response: { "historicalFunding": [{"ticker","rate","price","effectiveAt"...}] }
func (d *DYDXClient) GetLastFundingPayment(ctx context.Context, symbol string) (*FundingPayment, error) {
	raw, err := d.indexerGet(ctx, "/historicalFunding/"+symbol+"?limit=1")
	if err != nil {
		return nil, err
	}
	var resp struct {
		HistoricalFunding []struct {
			Rate        string `json:"rate"`
			EffectiveAt string `json:"effectiveAt"`
		} `json:"historicalFunding"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("dydx parse historicalFunding: %w", err)
	}
	if len(resp.HistoricalFunding) == 0 {
		return nil, nil
	}
	ts, _ := time.Parse(time.RFC3339Nano, resp.HistoricalFunding[0].EffectiveAt)
	return &FundingPayment{Ts: ts, Rate: parseFloat(resp.HistoricalFunding[0].Rate)}, nil
}

// GetAccountBalance fetches the subaccount equity + freeCollateral in USDC
// (USD-equivalent) from the indexer.
//
// Endpoint: GET /v4/addresses/<addr>/subaccountNumber/<n>
// Response (verified against trader/client_dydx.go and dYdX v4 indexer docs):
//   { "subaccount": {
//       "equity": "1234.56",            // USD-quote (USDC), as decimal string
//       "freeCollateral": "987.65",
//       ...
//   } }
func (d *DYDXClient) GetAccountBalance(ctx context.Context) (*AccountBalance, error) {
	subPath := fmt.Sprintf("/addresses/%s/subaccountNumber/%d", d.address, d.subaccount)
	raw, err := d.indexerGet(ctx, subPath)
	if err != nil {
		return nil, err
	}
	var subResp struct {
		Subaccount struct {
			Equity         string `json:"equity"`
			FreeCollateral string `json:"freeCollateral"`
		} `json:"subaccount"`
	}
	if err := json.Unmarshal(raw, &subResp); err != nil {
		return nil, fmt.Errorf("dydx parse subaccount: %w", err)
	}
	return &AccountBalance{
		Exchange:       "dydx",
		TotalEquityUSD: parseFloat(subResp.Subaccount.Equity),
		FreeUSD:        parseFloat(subResp.Subaccount.FreeCollateral),
		Currency:       "USDC",
		Raw:            truncateRaw(string(raw)),
	}, nil
}

// truncateRaw clips a raw JSON snippet to 500 chars for audit storage.
func truncateRaw(s string) string {
	if len(s) <= 500 {
		return s
	}
	return s[:500] + "...(truncated)"
}

// SetLeverage on dYdX v4 is a no-op: leverage on dYdX v4 is a property of the
// subaccount cross-margin equity, not configurable per-symbol via the indexer
// or order-relay. The actual effective leverage is determined by deposited
// collateral vs. open notional. We log the requested value and return nil so
// callers can run uniformly across exchanges.
func (d *DYDXClient) SetLeverage(_ context.Context, symbol string, leverage int) error {
	d.log.Info("dydx: SetLeverage is a no-op (cross-margin subaccount)",
		zap.String("symbol", symbol),
		zap.Int("requested_leverage", leverage),
	)
	return nil
}

// --- helpers ---

func parseFloat(s string) float64 {
	var f float64
	fmt.Sscanf(s, "%f", &f)
	return f
}

func absFloat(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

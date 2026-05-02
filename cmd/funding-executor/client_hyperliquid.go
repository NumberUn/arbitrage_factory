package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Hyperliquid client (minimal, funding-executor only) — Phase 1.
//
// Phase 1 scope: signing helper + read-only methods. Order placement,
// cancellation and leverage configuration are stubbed out and returned as
// `not yet implemented` errors so the binary compiles against the existing
// Exchange interface; they land in Phase 2 / Phase 3 follow-ups.
//
// Endpoints (verified against the Hyperliquid docs and Python SDK):
//
//   POST /info  — read-only state. Body shape:
//     {"type":"clearinghouseState","user":"0x..."}        — equity / margin / positions
//     {"type":"metaAndAssetCtxs"}                          — universe + funding/markPx
//     {"type":"userFunding","user":"0x...","startTime":<ms>} — realised funding rows
//
//   POST /exchange — signed actions (orders, cancels, updateLeverage).
//     Phase 2/3 territory; not used by this file.
//
// All requests use `Content-Type: application/json` and no other headers.
//
// Two URL bases:
//   mainnet: https://api.hyperliquid.xyz
//   testnet: https://api.hyperliquid-testnet.xyz
// The constructor receives the URL via HyperliquidOpts.APIBaseURL; main.go
// chooses mainnet vs testnet from env (HYPERLIQUID_USE_TESTNET).
// =============================================================================

// hyperliquidAPIURL is a var (not const) so tests can point it at
// httptest.Server. The default is testnet because Phase 1+2 development runs
// exclusively against testnet (per spec §11). Production deploys will set
// HYPERLIQUID_USE_TESTNET=false to override.
var hyperliquidAPIURL = "https://api.hyperliquid-testnet.xyz"

// HyperliquidOpts is the constructor input for NewHyperliquidClient.
//
// AccountAddr is the master EOA whose subaccount we trade. SignerKey may be
// either the master EOA's own private key (testnet smoke) or an approved
// agent wallet's key (production). Hyperliquid resolves the correct account
// via the signature alone; AccountAddr is only used for /info reads (which
// are address-keyed).
type HyperliquidOpts struct {
	APIBaseURL  string        // mainnet or testnet base URL (no trailing slash)
	AccountAddr string        // 0x-prefixed master EOA whose state we read
	SignerKey   string        // hex private key; "0x" prefix optional
	HTTPTimeout time.Duration // 0 → 45s default
	IsMainnet   bool          // sets phantom-agent source ("a"|"b"). Default false (testnet).
}

// HyperliquidClient is the funding-executor's minimal Hyperliquid client.
//
// It mirrors DYDXClient / BitMEXClient in shape: stateless (no caches in
// Phase 1; the meta cache lands in Phase 2 alongside PlaceMarketOrder), single
// httpClient, holds a parsed *ecdsa.PrivateKey for /exchange signing.
type HyperliquidClient struct {
	apiURL      string
	accountAddr string
	signer      *ecdsa.PrivateKey
	isMainnet   bool
	httpClient  *http.Client
	log         *zap.Logger
}

// NewHyperliquidClient builds a Hyperliquid client. The signer key is parsed
// up-front so a malformed key fails fast at construction rather than at first
// /exchange call.
func NewHyperliquidClient(opts HyperliquidOpts, log *zap.Logger) (*HyperliquidClient, error) {
	pk, err := hlParsePrivKey(opts.SignerKey)
	if err != nil {
		return nil, err
	}
	if opts.AccountAddr == "" {
		return nil, fmt.Errorf("hyperliquid: AccountAddr is required")
	}
	apiURL := strings.TrimRight(opts.APIBaseURL, "/")
	if apiURL == "" {
		apiURL = hyperliquidAPIURL
	}
	timeout := opts.HTTPTimeout
	if timeout == 0 {
		// Hyperliquid block time is 0.1s and indexer lag is typically <1s; 45s
		// matches the dYdX client and gives plenty of headroom for slow `info`
		// queries under load.
		timeout = 45 * time.Second
	}
	return &HyperliquidClient{
		apiURL:      apiURL,
		accountAddr: opts.AccountAddr,
		signer:      pk,
		isMainnet:   opts.IsMainnet,
		httpClient:  &http.Client{Timeout: timeout},
		log:         log,
	}, nil
}

func (c *HyperliquidClient) Name() string { return "hyperliquid" }

// infoPost performs a POST against /info with the given JSON body, returning
// the raw response payload. Caller parses.
func (c *HyperliquidClient) infoPost(ctx context.Context, body interface{}) (json.RawMessage, error) {
	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("hyperliquid info marshal: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, "POST", c.apiURL+"/info", bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("hyperliquid info request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("hyperliquid info http: %w", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("hyperliquid info read: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("hyperliquid info: status %d: %s", resp.StatusCode, string(respBody))
	}
	return json.RawMessage(respBody), nil
}

// GetAccountBalance reads `clearinghouseState` for the configured master
// address and reports total USD-equivalent equity (USDC) plus free collateral
// (`withdrawable`).
//
// Endpoint: POST /info  body={"type":"clearinghouseState","user":"<addr>"}
// Response shape (verified against spec §3.2):
//
//	{
//	  "marginSummary": {"accountValue":"...","totalMarginUsed":"...", ...},
//	  "withdrawable":  "...",                       // free collateral
//	  "assetPositions":[{...}]                      // see GetPosition
//	}
func (c *HyperliquidClient) GetAccountBalance(ctx context.Context) (*AccountBalance, error) {
	body := map[string]string{"type": "clearinghouseState", "user": c.accountAddr}
	raw, err := c.infoPost(ctx, body)
	if err != nil {
		return nil, err
	}
	var resp struct {
		MarginSummary struct {
			AccountValue string `json:"accountValue"`
		} `json:"marginSummary"`
		Withdrawable string `json:"withdrawable"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("hyperliquid parse clearinghouseState: %w", err)
	}
	return &AccountBalance{
		Exchange:       "hyperliquid",
		TotalEquityUSD: parseFloat(resp.MarginSummary.AccountValue),
		FreeUSD:        parseFloat(resp.Withdrawable),
		Currency:       "USDC",
		Raw:            truncateRaw(string(raw)),
	}, nil
}

// GetPosition reads `clearinghouseState` and filters `assetPositions[]` by
// symbol (the `coin` field). Returns a zero-Size PositionInfo when no
// position matches — same convention as DYDXClient / BitMEXClient.
//
// Sign convention: `szi` is signed (`-12345.67` short; `+12345.67` long), so
// we copy it through directly without folding via a separate Side field.
//
// Maintenance margin: Hyperliquid does NOT report it directly on
// clearinghouseState. The spec recommends deriving it as
// `positionValue / maxLeverage * 0.5` (Hyperliquid: maintenance = ½ × initial,
// initial = 1/maxLeverage). For Phase 1 we do not yet load `meta` (the source
// of `maxLeverage`); we leave MaintenanceMargin = 0 and let the Phase 3
// /exchange wiring add the meta cache. The downstream monitor's danger metric
// is MM/EquityUSD, so a zero MM during Phase 1 reads cleanly as "no danger
// signal yet" rather than corrupting the metric — Phase 1 is read-only smoke.
//
// EquityUSD: per spec §3.2, marginSummary.accountValue is the
// subaccount-level USD equity that backs THIS position (Hyperliquid uses one
// USDC pool for all perps, like dYdX's cross-margin subaccount). We surface it
// here so safeRatio() can compute MM/Equity uniformly across exchanges (T-125
// convention: EquityUSD is plumbed through PositionInfo and used by the
// danger metric; MarginUsedUSD is audit-only).
func (c *HyperliquidClient) GetPosition(ctx context.Context, symbol string) (*PositionInfo, error) {
	body := map[string]string{"type": "clearinghouseState", "user": c.accountAddr}
	raw, err := c.infoPost(ctx, body)
	if err != nil {
		return nil, err
	}
	var resp struct {
		AssetPositions []struct {
			Position struct {
				Coin          string `json:"coin"`
				Szi           string `json:"szi"`
				EntryPx       string `json:"entryPx"`
				PositionValue string `json:"positionValue"`
				MarginUsed    string `json:"marginUsed"`
				LiquidationPx string `json:"liquidationPx"`
			} `json:"position"`
		} `json:"assetPositions"`
		MarginSummary struct {
			AccountValue string `json:"accountValue"`
		} `json:"marginSummary"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("hyperliquid parse clearinghouseState: %w", err)
	}

	info := &PositionInfo{Symbol: symbol}
	info.EquityUSD = parseFloat(resp.MarginSummary.AccountValue)
	for _, ap := range resp.AssetPositions {
		if ap.Position.Coin != symbol {
			continue
		}
		info.Size = parseFloat(ap.Position.Szi) // signed; +long, -short
		info.MarginUsedUSD = parseFloat(ap.Position.MarginUsed)
		break
	}

	// Best-effort mark price from metaAndAssetCtxs. Failures here are non-fatal
	// for Phase 1: the position size + margin are the load-bearing fields, and
	// callers tolerate MarkPrice=0 (BitMEX zero-fill paths do the same).
	if mp, err := c.fetchMarkPrice(ctx, symbol); err == nil {
		info.MarkPrice = mp
	} else {
		c.log.Debug("hyperliquid: mark price fetch failed (non-fatal in Phase 1)",
			zap.String("symbol", symbol), zap.Error(err))
	}

	return info, nil
}

// fetchMarkPrice reads metaAndAssetCtxs and returns the markPx for the named
// coin. Caches nothing in Phase 1; the meta cache lands alongside
// PlaceMarketOrder in Phase 2.
func (c *HyperliquidClient) fetchMarkPrice(ctx context.Context, symbol string) (float64, error) {
	universe, ctxs, err := c.fetchMetaAndAssetCtxs(ctx)
	if err != nil {
		return 0, err
	}
	for i, u := range universe {
		if u.Name == symbol {
			if i < len(ctxs) {
				return parseFloat(ctxs[i].MarkPx), nil
			}
		}
	}
	return 0, fmt.Errorf("hyperliquid: symbol %s not in universe", symbol)
}

// hlUniverseEntry / hlAssetCtx are the parsed shapes from metaAndAssetCtxs.
type hlUniverseEntry struct {
	Name        string `json:"name"`
	SzDecimals  int    `json:"szDecimals"`
	MaxLeverage int    `json:"maxLeverage"`
}

type hlAssetCtx struct {
	Funding   string `json:"funding"`   // hourly rate as decimal string
	MarkPx    string `json:"markPx"`
	OraclePx  string `json:"oraclePx"`
	MidPx     string `json:"midPx"`
	Premium   string `json:"premium"`
}

// fetchMetaAndAssetCtxs returns the (universe, assetCtxs) pair from
// /info {"type":"metaAndAssetCtxs"}. The universe[i] and assetCtxs[i] arrays
// are index-aligned per the Hyperliquid docs.
//
// Response is a JSON array of length 2:
//
//	[ {"universe":[{name,szDecimals,maxLeverage,...}, ...]},
//	  [{funding,markPx,...}, ...] ]
func (c *HyperliquidClient) fetchMetaAndAssetCtxs(ctx context.Context) ([]hlUniverseEntry, []hlAssetCtx, error) {
	body := map[string]string{"type": "metaAndAssetCtxs"}
	raw, err := c.infoPost(ctx, body)
	if err != nil {
		return nil, nil, err
	}
	var top []json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil, nil, fmt.Errorf("hyperliquid parse metaAndAssetCtxs (outer): %w", err)
	}
	if len(top) != 2 {
		return nil, nil, fmt.Errorf("hyperliquid metaAndAssetCtxs: expected 2-element array, got %d", len(top))
	}
	var meta struct {
		Universe []hlUniverseEntry `json:"universe"`
	}
	if err := json.Unmarshal(top[0], &meta); err != nil {
		return nil, nil, fmt.Errorf("hyperliquid parse metaAndAssetCtxs (meta): %w", err)
	}
	var ctxs []hlAssetCtx
	if err := json.Unmarshal(top[1], &ctxs); err != nil {
		return nil, nil, fmt.Errorf("hyperliquid parse metaAndAssetCtxs (ctxs): %w", err)
	}
	return meta.Universe, ctxs, nil
}

// GetCurrentFunding reads `metaAndAssetCtxs`, looks up the requested symbol
// in `universe[]`, and returns the corresponding funding rate from
// `assetCtxs[]`. Funding interval on Hyperliquid is 1 hour, fixed.
func (c *HyperliquidClient) GetCurrentFunding(ctx context.Context, symbol string) (*FundingInfo, error) {
	universe, ctxs, err := c.fetchMetaAndAssetCtxs(ctx)
	if err != nil {
		return nil, err
	}
	for i, u := range universe {
		if u.Name != symbol {
			continue
		}
		if i >= len(ctxs) {
			return nil, fmt.Errorf("hyperliquid: assetCtxs short for symbol %s (idx %d)", symbol, i)
		}
		return &FundingInfo{
			Rate:          parseFloat(ctxs[i].Funding),
			IntervalHours: 1, // Hyperliquid: hourly funding, fixed
			NextFundingTs: nextTopOfHourUTC(time.Now()),
		}, nil
	}
	return nil, fmt.Errorf("hyperliquid: symbol %s not in universe", symbol)
}

// nextTopOfHourUTC rounds `now` up to the next exact UTC top-of-hour.
// Hyperliquid crystallises funding at HH:00:00 UTC; this is the rate
// crystallisation timestamp the executor uses for `NextFundingTs`.
func nextTopOfHourUTC(now time.Time) time.Time {
	utc := now.UTC()
	return time.Date(utc.Year(), utc.Month(), utc.Day(), utc.Hour()+1, 0, 0, 0, time.UTC)
}

// GetLastFundingPayment returns the most-recent realised funding payment for
// the configured user account on `symbol`.
//
// Endpoint: POST /info  body={"type":"userFunding","user":"<addr>","startTime":<ms>}
// Response (verified against spec §8):
//
//	[ {"time":1714512000000,"coin":"SEI","usdc":"1.234",
//	   "szi":"-12345","fundingRate":"0.0001125"}, ...
//	]
//
// startTime is set to (now − 25 hours) so we always cover the most recent
// hourly crystallisation even if monitor.go runs at the very top of the hour
// just before a new payment lands. The endpoint returns rows in ascending
// time order; we walk backwards to pick the latest matching `coin`.
//
// Returns (nil, nil) when there is no historical funding payment for the
// user/coin pair (matches dYdX behaviour).
func (c *HyperliquidClient) GetLastFundingPayment(ctx context.Context, symbol string) (*FundingPayment, error) {
	startMs := time.Now().UTC().Add(-25*time.Hour).UnixMilli()
	body := map[string]interface{}{
		"type":      "userFunding",
		"user":      c.accountAddr,
		"startTime": startMs,
	}
	raw, err := c.infoPost(ctx, body)
	if err != nil {
		return nil, err
	}
	// Two response shapes have been seen in the wild — the spec documents the
	// flat array, but some Hyperliquid deployments wrap it in a top-level
	// {"fundingHistory": [...]} envelope. Try the array first; on parse
	// failure fall back to the wrapped form.
	var rows []struct {
		Time        int64  `json:"time"`
		Coin        string `json:"coin"`
		USDC        string `json:"usdc"`
		Szi         string `json:"szi"`
		FundingRate string `json:"fundingRate"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		var wrap struct {
			Rows []struct {
				Time        int64  `json:"time"`
				Coin        string `json:"coin"`
				USDC        string `json:"usdc"`
				Szi         string `json:"szi"`
				FundingRate string `json:"fundingRate"`
			} `json:"fundingHistory"`
		}
		if err2 := json.Unmarshal(raw, &wrap); err2 != nil {
			return nil, fmt.Errorf("hyperliquid parse userFunding: %w", err)
		}
		for _, r := range wrap.Rows {
			rows = append(rows, struct {
				Time        int64  `json:"time"`
				Coin        string `json:"coin"`
				USDC        string `json:"usdc"`
				Szi         string `json:"szi"`
				FundingRate string `json:"fundingRate"`
			}{r.Time, r.Coin, r.USDC, r.Szi, r.FundingRate})
		}
	}
	// Walk in reverse so we pick the latest row matching `symbol`.
	for i := len(rows) - 1; i >= 0; i-- {
		r := rows[i]
		if r.Coin != symbol {
			continue
		}
		return &FundingPayment{
			Ts:   time.UnixMilli(r.Time),
			Rate: parseFloat(r.FundingRate),
		}, nil
	}
	return nil, nil
}

// =============================================================================
// Phase 2 / Phase 3 stubs — the Exchange interface contract requires these
// methods exist. Each returns a clear "not yet implemented" error so the
// binary compiles and the lifecycle layer fails loudly on hl-bingx-sei opens
// until Phase 2/3 lands.
// =============================================================================

// PlaceMarketOrder will sign and POST a Hyperliquid `order` action via
// /exchange (IOC limit at slippage-adjusted price). Phase 2.
func (c *HyperliquidClient) PlaceMarketOrder(_ context.Context, _ MarketOrder) (*OrderResult, error) {
	return nil, fmt.Errorf("hyperliquid: PlaceMarketOrder not yet implemented (Phase 2)")
}

// CancelOrder will sign and POST a Hyperliquid `cancel` action. Phase 2.
func (c *HyperliquidClient) CancelOrder(_ context.Context, _ string) error {
	return fmt.Errorf("hyperliquid: CancelOrder not yet implemented (Phase 2)")
}

// SetLeverage will sign and POST a Hyperliquid `updateLeverage` action with
// `isCross:true`. Phase 3.
func (c *HyperliquidClient) SetLeverage(_ context.Context, _ string, _ int) error {
	return fmt.Errorf("hyperliquid: SetLeverage not yet implemented (Phase 3)")
}

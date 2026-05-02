package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

// =============================================================================
// Hyperliquid client unit tests — Phase 1.
//
// Two layers:
//   1. TestHLSign_GoldenVector — pinned (action, vault, nonce, isMainnet,
//      privKey) → expected (r,s,v) tuples lifted verbatim from the Python
//      SDK's tests/signing_test.py. Locks msgpack canonicalisation + EIP-712
//      against the reference. ANY divergence breaks every signature.
//
//   2. TestHLClient_* — read-only methods exercised against an
//      httptest.Server returning canned `clearinghouseState`,
//      `metaAndAssetCtxs` and `userFunding` payloads. No signing path
//      involved (Phase 1 read methods don't sign).
//
// Source of golden vectors (same priv key as Python tests, same actions):
//
//   github.com/hyperliquid-dex/hyperliquid-python-sdk
//     tests/signing_test.py @ master, fetched 2026-05-02.
// =============================================================================

const hlGoldenPrivKey = "0123456789012345678901234567890123456789012345678901234567890123"

// hlDummyAction mirrors Python's
//
//	{"type":"dummy","num":float_to_int_for_hashing(1000)}  // 1000 * 10^8.
//
// `num` MUST be uint64 so msgpack picks the unsigned-int format Python's
// msgpack defaults to for positive 5-byte+ values.
type hlDummyAction struct {
	Type string `msgpack:"type"`
	Num  uint64 `msgpack:"num"`
}

// hlGoldenLimitTif / hlGoldenLimitWrap / hlGoldenOrderWire / hlGoldenOrderAction
// mirror the Python SDK's OrderWire / order_wires_to_order_action shapes,
// with msgpack tags ordered to match Python dict insertion order
// (`a, b, p, s, r, t, c?` then `type, orders, grouping`).
type hlGoldenLimitTif struct {
	Tif string `msgpack:"tif"`
}
type hlGoldenLimitWrap struct {
	Limit hlGoldenLimitTif `msgpack:"limit"`
}
type hlGoldenOrderWireNoCloid struct {
	A int               `msgpack:"a"`
	B bool              `msgpack:"b"`
	P string            `msgpack:"p"`
	S string            `msgpack:"s"`
	R bool              `msgpack:"r"`
	T hlGoldenLimitWrap `msgpack:"t"`
}
type hlGoldenOrderActionNoCloid struct {
	Type     string                     `msgpack:"type"`
	Orders   []hlGoldenOrderWireNoCloid `msgpack:"orders"`
	Grouping string                     `msgpack:"grouping"`
}
type hlGoldenOrderWireCloid struct {
	A int               `msgpack:"a"`
	B bool              `msgpack:"b"`
	P string            `msgpack:"p"`
	S string            `msgpack:"s"`
	R bool              `msgpack:"r"`
	T hlGoldenLimitWrap `msgpack:"t"`
	C string            `msgpack:"c"`
}
type hlGoldenOrderActionCloid struct {
	Type     string                   `msgpack:"type"`
	Orders   []hlGoldenOrderWireCloid `msgpack:"orders"`
	Grouping string                   `msgpack:"grouping"`
}
type hlGoldenScheduleCancel struct {
	Type string `msgpack:"type"`
}

// TestHLSign_GoldenVector pins L1-action signing against the Python SDK's
// reference outputs. If any of these diverge, every order/cancel/leverage
// signature is rejected by Hyperliquid. The cases cover:
//
//	1. Simple {type, num} action — mainnet + testnet. (Catches integer-encoding
//	   regressions: the `num` field must use msgpack's unsigned-int form.)
//	2. Order wire without cloid — mainnet + testnet. (Catches msgpack key-order
//	   regressions on nested OrderWire / OrderAction.)
//	3. Vault-bound action — mainnet. (Catches the 0x01||addr20 prefix.)
//	4. Order wire with cloid — mainnet. (Catches the optional `c` field.)
//	5. scheduleCancel without `time` — mainnet. (Catches the no-num path.)
func TestHLSign_GoldenVector(t *testing.T) {
	pk, err := hlParsePrivKey(hlGoldenPrivKey)
	if err != nil {
		t.Fatalf("parse priv key: %v", err)
	}

	type vector struct {
		name      string
		action    interface{}
		vault     *common.Address
		nonce     uint64
		isMainnet bool
		expR      string
		expS      string
		expV      int
	}

	vaultAddr := common.HexToAddress("0x1719884eb866cb12b2287399b15f7db5e7d775ea")

	orderActionGtc := hlGoldenOrderActionNoCloid{
		Type: "order",
		Orders: []hlGoldenOrderWireNoCloid{{
			A: 1, B: true, P: "100", S: "100", R: false,
			T: hlGoldenLimitWrap{Limit: hlGoldenLimitTif{Tif: "Gtc"}},
		}},
		Grouping: "na",
	}
	orderActionWithCloid := hlGoldenOrderActionCloid{
		Type: "order",
		Orders: []hlGoldenOrderWireCloid{{
			A: 1, B: true, P: "100", S: "100", R: false,
			T: hlGoldenLimitWrap{Limit: hlGoldenLimitTif{Tif: "Gtc"}},
			C: "0x00000000000000000000000000000001",
		}},
		Grouping: "na",
	}

	dummy := hlDummyAction{Type: "dummy", Num: 100000000000}

	vectors := []vector{
		{
			name:      "dummy_mainnet",
			action:    dummy,
			isMainnet: true,
			expR:      "0x53749d5b30552aeb2fca34b530185976545bb22d0b3ce6f62e31be961a59298",
			expS:      "0x755c40ba9bf05223521753995abb2f73ab3229be8ec921f350cb447e384d8ed8",
			expV:      27,
		},
		{
			name:      "dummy_testnet",
			action:    dummy,
			isMainnet: false,
			expR:      "0x542af61ef1f429707e3c76c5293c80d01f74ef853e34b76efffcb57e574f9510",
			expS:      "0x17b8b32f086e8cdede991f1e2c529f5dd5297cbe8128500e00cbaf766204a613",
			expV:      28,
		},
		{
			name:      "order_no_cloid_mainnet",
			action:    orderActionGtc,
			isMainnet: true,
			expR:      "0xd65369825a9df5d80099e513cce430311d7d26ddf477f5b3a33d2806b100d78e",
			expS:      "0x2b54116ff64054968aa237c20ca9ff68000f977c93289157748a3162b6ea940e",
			expV:      28,
		},
		{
			name:      "order_no_cloid_testnet",
			action:    orderActionGtc,
			isMainnet: false,
			expR:      "0x82b2ba28e76b3d761093aaded1b1cdad4960b3af30212b343fb2e6cdfa4e3d54",
			expS:      "0x6b53878fc99d26047f4d7e8c90eb98955a109f44209163f52d8dc4278cbbd9f5",
			expV:      27,
		},
		{
			name:      "vault_dummy_mainnet",
			action:    dummy,
			vault:     &vaultAddr,
			isMainnet: true,
			expR:      "0x3c548db75e479f8012acf3000ca3a6b05606bc2ec0c29c50c515066a326239",
			expS:      "0x4d402be7396ce74fbba3795769cda45aec00dc3125a984f2a9f23177b190da2c",
			expV:      28,
		},
		{
			name:      "order_with_cloid_mainnet",
			action:    orderActionWithCloid,
			isMainnet: true,
			expR:      "0x41ae18e8239a56cacbc5dad94d45d0b747e5da11ad564077fcac71277a946e3",
			expS:      "0x3c61f667e747404fe7eea8f90ab0e76cc12ce60270438b2058324681a00116da",
			expV:      27,
		},
		{
			name:      "schedule_cancel_no_time_mainnet",
			action:    hlGoldenScheduleCancel{Type: "scheduleCancel"},
			isMainnet: true,
			expR:      "0x6cdfb286702f5917e76cd9b3b8bf678fcc49aec194c02a73e6d4f16891195df9",
			expS:      "0x6557ac307fa05d25b8d61f21fb8a938e703b3d9bf575f6717ba21ec61261b2a0",
			expV:      27,
		},
	}

	for _, v := range vectors {
		t.Run(v.name, func(t *testing.T) {
			sig, err := hlSignL1Action(pk, v.action, v.vault, v.nonce, nil, v.isMainnet)
			if err != nil {
				t.Fatalf("sign: %v", err)
			}
			if sig.R != v.expR {
				t.Errorf("r mismatch:\n  got %s\n  exp %s", sig.R, v.expR)
			}
			if sig.S != v.expS {
				t.Errorf("s mismatch:\n  got %s\n  exp %s", sig.S, v.expS)
			}
			if sig.V != v.expV {
				t.Errorf("v=%d, want %d", sig.V, v.expV)
			}
		})
	}
}

// =============================================================================
// HTTP-mocked tests for read-only methods.
//
// We mutate hyperliquidAPIURL for the test duration so the client points at
// the mock server. fakeHLServer routes /info by the body's `type` field.
// =============================================================================

type fakeHLServer struct {
	t        *testing.T
	respond  map[string]string // type → JSON body
	lastBody []byte
}

func (f *fakeHLServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.lastBody = body
		var probe struct {
			Type string `json:"type"`
		}
		_ = json.Unmarshal(body, &probe)
		resp, ok := f.respond[probe.Type]
		if !ok {
			f.t.Fatalf("fakeHLServer: no canned response for type=%q", probe.Type)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(resp))
	})
}

// withFakeHL points hyperliquidAPIURL at the test server for the duration
// of fn.
func withFakeHL(t *testing.T, srv *httptest.Server, fn func()) {
	t.Helper()
	prev := hyperliquidAPIURL
	hyperliquidAPIURL = srv.URL
	defer func() { hyperliquidAPIURL = prev }()
	fn()
}

// newTestHLClient builds a HyperliquidClient pointing at base. Uses the
// golden priv key so we always have a valid signer (read paths don't use it
// but the constructor enforces validity).
func newTestHLClient(t *testing.T, base string) *HyperliquidClient {
	t.Helper()
	c, err := NewHyperliquidClient(HyperliquidOpts{
		APIBaseURL:  base,
		AccountAddr: "0x000000000000000000000000000000000000dEaD",
		SignerKey:   hlGoldenPrivKey,
		IsMainnet:   false,
	}, mustZapNop())
	if err != nil {
		t.Fatalf("NewHyperliquidClient: %v", err)
	}
	return c
}

// TestHLClient_GetAccountBalance verifies parsing of clearinghouseState into
// AccountBalance: TotalEquityUSD = marginSummary.accountValue,
// FreeUSD = withdrawable, Currency = "USDC".
func TestHLClient_GetAccountBalance(t *testing.T) {
	body := `{
		"marginSummary": {"accountValue":"10234.56","totalMarginUsed":"2100.00"},
		"withdrawable": "8134.56",
		"assetPositions": []
	}`
	srv := httptest.NewServer((&fakeHLServer{
		t:       t,
		respond: map[string]string{"clearinghouseState": body},
	}).handler())
	defer srv.Close()

	withFakeHL(t, srv, func() {
		c := newTestHLClient(t, srv.URL)
		bal, err := c.GetAccountBalance(context.Background())
		if err != nil {
			t.Fatalf("GetAccountBalance: %v", err)
		}
		if bal.Exchange != "hyperliquid" {
			t.Errorf("Exchange=%q want hyperliquid", bal.Exchange)
		}
		if bal.TotalEquityUSD != 10234.56 {
			t.Errorf("TotalEquityUSD=%v want 10234.56", bal.TotalEquityUSD)
		}
		if bal.FreeUSD != 8134.56 {
			t.Errorf("FreeUSD=%v want 8134.56", bal.FreeUSD)
		}
		if bal.Currency != "USDC" {
			t.Errorf("Currency=%q want USDC", bal.Currency)
		}
		if !strings.Contains(bal.Raw, `"accountValue":"10234.56"`) {
			t.Errorf("Raw missing accountValue: %s", bal.Raw)
		}
	})
}

// TestHLClient_GetPosition verifies clearinghouseState parsing for one open
// short SEI position. Sign convention: szi="-12345.67" → Size=-12345.67 (no
// folding via a separate Side field). Also verifies EquityUSD plumb-through.
//
// metaAndAssetCtxs is mocked to return a markPx so the optional mark-price
// fill-in works.
func TestHLClient_GetPosition(t *testing.T) {
	chs := `{
		"marginSummary": {"accountValue":"10234.56","totalMarginUsed":"2100.00"},
		"withdrawable": "8134.56",
		"assetPositions": [
			{"type":"oneWay","position":{
				"coin":"SEI","szi":"-12345.67","entryPx":"0.4321",
				"positionValue":"5331.94","unrealizedPnl":"12.34",
				"marginUsed":"1066.39","liquidationPx":"0.5102"}}
		]
	}`
	mac := `[
		{"universe":[
			{"name":"BTC","szDecimals":5,"maxLeverage":50},
			{"name":"SEI","szDecimals":1,"maxLeverage":5}
		]},
		[
			{"funding":"0.000005","markPx":"50000.0","oraclePx":"50000.0","midPx":"50000.0","premium":"0"},
			{"funding":"0.0000125","markPx":"0.4322","oraclePx":"0.4319","midPx":"0.4321","premium":"0.00007"}
		]
	]`
	srv := httptest.NewServer((&fakeHLServer{
		t: t,
		respond: map[string]string{
			"clearinghouseState": chs,
			"metaAndAssetCtxs":   mac,
		},
	}).handler())
	defer srv.Close()

	withFakeHL(t, srv, func() {
		c := newTestHLClient(t, srv.URL)
		pos, err := c.GetPosition(context.Background(), "SEI")
		if err != nil {
			t.Fatalf("GetPosition: %v", err)
		}
		if pos.Symbol != "SEI" {
			t.Errorf("Symbol=%q want SEI", pos.Symbol)
		}
		if pos.Size != -12345.67 {
			t.Errorf("Size=%v want -12345.67 (signed: short)", pos.Size)
		}
		if pos.MarkPrice != 0.4322 {
			t.Errorf("MarkPrice=%v want 0.4322 (from metaAndAssetCtxs)", pos.MarkPrice)
		}
		if pos.MarginUsedUSD != 1066.39 {
			t.Errorf("MarginUsedUSD=%v want 1066.39", pos.MarginUsedUSD)
		}
		if pos.EquityUSD != 10234.56 {
			t.Errorf("EquityUSD=%v want 10234.56 (T-125 plumb-through)", pos.EquityUSD)
		}
	})
}

// TestHLClient_GetPosition_NotOpen verifies the zero-Size path when the user
// has no position for the requested symbol — same convention as the dYdX /
// BitMEX clients.
func TestHLClient_GetPosition_NotOpen(t *testing.T) {
	chs := `{
		"marginSummary": {"accountValue":"500.0"},
		"withdrawable": "500.0",
		"assetPositions": []
	}`
	mac := `[
		{"universe":[{"name":"SEI","szDecimals":1,"maxLeverage":5}]},
		[{"funding":"0.0001","markPx":"0.43","oraclePx":"0.43","midPx":"0.43","premium":"0"}]
	]`
	srv := httptest.NewServer((&fakeHLServer{
		t: t,
		respond: map[string]string{
			"clearinghouseState": chs,
			"metaAndAssetCtxs":   mac,
		},
	}).handler())
	defer srv.Close()

	withFakeHL(t, srv, func() {
		c := newTestHLClient(t, srv.URL)
		pos, err := c.GetPosition(context.Background(), "SEI")
		if err != nil {
			t.Fatalf("GetPosition: %v", err)
		}
		if pos.Size != 0 {
			t.Errorf("Size=%v want 0 (no open position)", pos.Size)
		}
		if pos.EquityUSD != 500.0 {
			t.Errorf("EquityUSD=%v want 500.0 (still surfaced when no position)", pos.EquityUSD)
		}
	})
}

// TestHLClient_GetCurrentFunding verifies that metaAndAssetCtxs is parsed,
// the universe[i] / assetCtxs[i] alignment is honoured, IntervalHours=1 is
// returned (Hyperliquid is hourly-fixed), and NextFundingTs lands on the
// next UTC top-of-hour.
func TestHLClient_GetCurrentFunding(t *testing.T) {
	mac := `[
		{"universe":[
			{"name":"BTC","szDecimals":5,"maxLeverage":50},
			{"name":"SEI","szDecimals":1,"maxLeverage":5}
		]},
		[
			{"funding":"0.000005","markPx":"50000.0","oraclePx":"50000.0","midPx":"50000.0","premium":"0"},
			{"funding":"0.0000125","markPx":"0.4322","oraclePx":"0.4319","midPx":"0.4321","premium":"0.00007"}
		]
	]`
	srv := httptest.NewServer((&fakeHLServer{
		t:       t,
		respond: map[string]string{"metaAndAssetCtxs": mac},
	}).handler())
	defer srv.Close()

	withFakeHL(t, srv, func() {
		c := newTestHLClient(t, srv.URL)
		f, err := c.GetCurrentFunding(context.Background(), "SEI")
		if err != nil {
			t.Fatalf("GetCurrentFunding: %v", err)
		}
		if f.Rate != 0.0000125 {
			t.Errorf("Rate=%v want 0.0000125", f.Rate)
		}
		if f.IntervalHours != 1 {
			t.Errorf("IntervalHours=%d want 1 (Hyperliquid is hourly-fixed)", f.IntervalHours)
		}
		// NextFundingTs must be in the future and at HH:00:00.
		if !f.NextFundingTs.After(time.Now().Add(-time.Second)) {
			t.Errorf("NextFundingTs %v not in future", f.NextFundingTs)
		}
		if f.NextFundingTs.Minute() != 0 || f.NextFundingTs.Second() != 0 {
			t.Errorf("NextFundingTs %v not on top-of-hour", f.NextFundingTs)
		}
	})
}

// TestHLClient_GetCurrentFunding_UnknownSymbol verifies that an unknown
// symbol surfaces a clear error (rather than a silent zero rate that would
// corrupt downstream APR calculations).
func TestHLClient_GetCurrentFunding_UnknownSymbol(t *testing.T) {
	mac := `[
		{"universe":[{"name":"BTC","szDecimals":5,"maxLeverage":50}]},
		[{"funding":"0.000005","markPx":"50000.0","oraclePx":"50000.0","midPx":"50000.0","premium":"0"}]
	]`
	srv := httptest.NewServer((&fakeHLServer{
		t:       t,
		respond: map[string]string{"metaAndAssetCtxs": mac},
	}).handler())
	defer srv.Close()

	withFakeHL(t, srv, func() {
		c := newTestHLClient(t, srv.URL)
		_, err := c.GetCurrentFunding(context.Background(), "ZZZ")
		if err == nil {
			t.Fatalf("expected error for unknown symbol")
		}
	})
}

// TestHLClient_GetLastFundingPayment verifies userFunding parsing: the
// most-recent matching `coin` row is returned with Ts and Rate populated.
//
// Two calls — one with the documented flat-array shape, one with the
// fundingHistory-wrapped form occasionally seen in the wild (defensive
// parse).
func TestHLClient_GetLastFundingPayment(t *testing.T) {
	flat := `[
		{"time":1714426800000,"coin":"SEI","usdc":"0.50","szi":"-1000","fundingRate":"0.0001"},
		{"time":1714430400000,"coin":"BTC","usdc":"0.10","szi":"0.05","fundingRate":"0.000005"},
		{"time":1714434000000,"coin":"SEI","usdc":"1.234","szi":"-1500","fundingRate":"0.0001125"}
	]`
	srv := httptest.NewServer((&fakeHLServer{
		t:       t,
		respond: map[string]string{"userFunding": flat},
	}).handler())
	defer srv.Close()

	withFakeHL(t, srv, func() {
		c := newTestHLClient(t, srv.URL)
		fp, err := c.GetLastFundingPayment(context.Background(), "SEI")
		if err != nil {
			t.Fatalf("GetLastFundingPayment: %v", err)
		}
		if fp == nil {
			t.Fatalf("got nil payment, want latest SEI row")
		}
		// Latest SEI row is time=1714434000000 → fundingRate=0.0001125.
		if fp.Rate != 0.0001125 {
			t.Errorf("Rate=%v want 0.0001125 (latest SEI row)", fp.Rate)
		}
		want := time.UnixMilli(1714434000000)
		if !fp.Ts.Equal(want) {
			t.Errorf("Ts=%v want %v", fp.Ts, want)
		}
	})
}

// TestHLClient_GetLastFundingPayment_Empty — empty array → (nil, nil).
func TestHLClient_GetLastFundingPayment_Empty(t *testing.T) {
	srv := httptest.NewServer((&fakeHLServer{
		t:       t,
		respond: map[string]string{"userFunding": `[]`},
	}).handler())
	defer srv.Close()

	withFakeHL(t, srv, func() {
		c := newTestHLClient(t, srv.URL)
		fp, err := c.GetLastFundingPayment(context.Background(), "SEI")
		if err != nil {
			t.Fatalf("GetLastFundingPayment: %v", err)
		}
		if fp != nil {
			t.Errorf("got %+v, want nil for empty userFunding response", fp)
		}
	})
}

// TestHLClient_StubsReturnNotImplemented — Phase 2/3 stubs must surface a
// clear "not yet implemented" error so a misconfigured deploy fails loudly
// at the lifecycle layer rather than silently no-opping.
func TestHLClient_StubsReturnNotImplemented(t *testing.T) {
	c, err := NewHyperliquidClient(HyperliquidOpts{
		APIBaseURL:  "http://localhost:0",
		AccountAddr: "0x000000000000000000000000000000000000dEaD",
		SignerKey:   hlGoldenPrivKey,
	}, mustZapNop())
	if err != nil {
		t.Fatalf("NewHyperliquidClient: %v", err)
	}
	if _, err := c.PlaceMarketOrder(context.Background(), MarketOrder{}); err == nil ||
		!strings.Contains(err.Error(), "Phase 2") {
		t.Errorf("PlaceMarketOrder err=%v, want Phase 2 stub", err)
	}
	if err := c.CancelOrder(context.Background(), "irrelevant"); err == nil ||
		!strings.Contains(err.Error(), "Phase 2") {
		t.Errorf("CancelOrder err=%v, want Phase 2 stub", err)
	}
	if err := c.SetLeverage(context.Background(), "SEI", 5); err == nil ||
		!strings.Contains(err.Error(), "Phase 3") {
		t.Errorf("SetLeverage err=%v, want Phase 3 stub", err)
	}
}

// TestHLClient_NameAndConstructorValidation — sanity checks on Name() and
// the constructor's pre-flight validation.
func TestHLClient_NameAndConstructorValidation(t *testing.T) {
	c, err := NewHyperliquidClient(HyperliquidOpts{
		APIBaseURL:  "http://localhost:0",
		AccountAddr: "0x000000000000000000000000000000000000dEaD",
		SignerKey:   hlGoldenPrivKey,
	}, mustZapNop())
	if err != nil {
		t.Fatalf("NewHyperliquidClient: %v", err)
	}
	if c.Name() != "hyperliquid" {
		t.Errorf("Name()=%q want hyperliquid", c.Name())
	}

	// Missing AccountAddr → error.
	if _, err := NewHyperliquidClient(HyperliquidOpts{
		SignerKey: hlGoldenPrivKey,
	}, mustZapNop()); err == nil {
		t.Errorf("expected error for missing AccountAddr")
	}

	// Malformed signer key → error.
	if _, err := NewHyperliquidClient(HyperliquidOpts{
		AccountAddr: "0xdead",
		SignerKey:   "not-hex",
	}, mustZapNop()); err == nil {
		t.Errorf("expected error for malformed SignerKey")
	}
}

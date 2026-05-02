package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// =============================================================================
// T-101 — fill attribution by clientId, not by recency.
//
// Background: dYdX short-term orders are matched in-memory by validators; the
// relay (Node sidecar) reports {status:"submitted", filled_size:0} immediately
// and the Go client polls /v4/fills until the fill shows up on the indexer.
//
// The bug fixed by T-101 was that pollFill grabbed the latest fill on the
// address+market regardless of which order it belonged to. Any concurrent or
// recent activity on the same wallet (open→close pairs, safety-net retries,
// manual UI trades) silently mis-attributed → wrong leg sizes / entry prices /
// P&L → real capital risk.
//
// These tests pin the new behaviour: pollFill MUST filter by clientId.
// =============================================================================

// fakeFill is a lightweight builder for indexer /v4/fills rows.
//
// T-122: the live /v4/fills endpoint does NOT return clientId — only orderId
// (UUID). ClientID is kept as a builder field for backward-compatibility with
// older test fixtures (it's just ignored by the rendered JSON).
type fakeFill struct {
	ClientID   string // unused in rendered JSON (T-122) — kept for fixture compatibility
	OrderID    string // UUID expected by the production matcher
	Size       string
	Price      string
	Fee        string
	CreatedAt  string
	ClobPairID int
}

// fillsBody renders the indexer /v4/fills response shape.
//
// T-122: only fields that the live indexer actually returns are emitted:
// size, price, fee, createdAt, orderId, clientMetadata. clientId is NOT
// emitted — the production code no longer reads it.
func fillsBody(fills ...fakeFill) string {
	rows := make([]string, 0, len(fills))
	for _, f := range fills {
		rows = append(rows, fmt.Sprintf(
			`{"size":%q,"price":%q,"fee":%q,"createdAt":%q,"orderId":%q,"clientMetadata":"0"}`,
			f.Size, f.Price, f.Fee, f.CreatedAt, f.OrderID,
		))
	}
	return `{"fills":[` + strings.Join(rows, ",") + `]}`
}

// fakeOrder is a builder for indexer /v4/orders array entries.
type fakeOrder struct {
	UUID       string
	ClientID   string
	Ticker     string
	ClobPairID int
}

// ordersBody renders the indexer /v4/orders response shape (an ARRAY, not a
// wrapped object — verified live in T-122).
func ordersBody(orders ...fakeOrder) string {
	rows := make([]string, 0, len(orders))
	for _, o := range orders {
		rows = append(rows, fmt.Sprintf(
			`{"id":%q,"clientId":%q,"clobPairId":"%d","ticker":%q,"orderFlags":"0"}`,
			o.UUID, o.ClientID, o.ClobPairID, o.Ticker,
		))
	}
	return `[` + strings.Join(rows, ",") + `]`
}

// fakeIndexer captures /v4/fills and /v4/orders queries and returns canned
// responses. fillsBody / ordersBody are returned for the matching path;
// fillsPerKey / ordersPerKey can vary the body per (address|subaccount|key)
// where key is the market for fills and the clientId for orders.
//
// ordersBodyFn — if non-nil — is consulted on every /orders call AFTER
// ordersPerKey/ordersBody, allowing tests to mutate the response across
// successive calls (used by the indexer-lag retry test).
type fakeIndexer struct {
	mu             sync.Mutex
	calls          []string
	fillsBody      string
	ordersBody     string
	fillsPerKey    map[string]string // key="address|subaccount|market"
	ordersPerKey   map[string]string // key="address|subaccount|clientId"
	ordersBodyFn   func(callIdx int) string
	ordersCallIdx  int
}

func (f *fakeIndexer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.calls = append(f.calls, r.URL.RequestURI())
		q := r.URL.Query()
		var body string
		switch {
		case strings.HasPrefix(r.URL.Path, "/orders"):
			key := q.Get("address") + "|" + q.Get("subaccountNumber") + "|" + q.Get("clientId")
			if b, ok := f.ordersPerKey[key]; ok {
				body = b
			} else if f.ordersBodyFn != nil {
				body = f.ordersBodyFn(f.ordersCallIdx)
			} else {
				body = f.ordersBody
			}
			f.ordersCallIdx++
		default: // /fills (and any future endpoints — only /fills exercised today)
			key := q.Get("address") + "|" + q.Get("subaccountNumber") + "|" + q.Get("market")
			body = f.fillsBody
			if b, ok := f.fillsPerKey[key]; ok {
				body = b
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	})
}

// fakeRelay accepts /order and returns a canned response. The response is
// stored once and replayed for every call. captures every received body for
// assertion.
type fakeRelay struct {
	mu        sync.Mutex
	bodies    [][]byte
	respondFn func(reqBody []byte) (status int, body string)
}

func (f *fakeRelay) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.bodies = append(f.bodies, body)
		f.mu.Unlock()
		status, respBody := f.respondFn(body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(respBody))
	})
}

// withFakeIndexer points the package-level dydxIndexerREST var at the given
// httptest.Server for the duration of the closure.
func withFakeIndexer(t *testing.T, srv *httptest.Server, fn func()) {
	t.Helper()
	prev := dydxIndexerREST
	dydxIndexerREST = srv.URL
	defer func() { dydxIndexerREST = prev }()
	fn()
}

// TestPollFill_FiltersByResolvedUUID — synthetic indexer response with 3 fills
// (different orderId UUIDs). After /v4/orders maps clientId=222 → uuid-222,
// pollFill returns ONLY that row's size/price/fee.
//
// T-122: matching is now UUID-based. The clientId on /v4/fills does not exist;
// resolution happens via /v4/orders.
func TestPollFill_FiltersByResolvedUUID(t *testing.T) {
	idx := &fakeIndexer{
		fillsBody: fillsBody(
			fakeFill{OrderID: "uuid-111", Size: "1.0", Price: "100", Fee: "0.10", CreatedAt: "2026-04-30T12:00:00.000Z"},
			fakeFill{OrderID: "uuid-222", Size: "2.0", Price: "200", Fee: "0.20", CreatedAt: "2026-04-30T12:00:01.000Z"},
			fakeFill{OrderID: "uuid-333", Size: "3.0", Price: "300", Fee: "0.30", CreatedAt: "2026-04-30T12:00:02.000Z"},
		),
		ordersBody: ordersBody(
			fakeOrder{UUID: "uuid-111", ClientID: "111", Ticker: "ETH-USD", ClobPairID: 1},
			fakeOrder{UUID: "uuid-222", ClientID: "222", Ticker: "ETH-USD", ClobPairID: 1},
			fakeOrder{UUID: "uuid-333", ClientID: "333", Ticker: "ETH-USD", ClobPairID: 1},
		),
	}
	srv := httptest.NewServer(idx.handler())
	defer srv.Close()

	withFakeIndexer(t, srv, func() {
		c := NewDYDXClient("dydx1abc", 0, "", mustZapNop())
		size, price, fee, err := c.pollFill(context.Background(), "ETH-USD", "222", nil)
		if err != nil {
			t.Fatalf("pollFill: %v", err)
		}
		if size != 2.0 {
			t.Errorf("size=%v want 2.0 (must match uuid-222 only)", size)
		}
		if price != 200 {
			t.Errorf("price=%v want 200 (must match uuid-222 only)", price)
		}
		if fee != 0.20 {
			t.Errorf("fee=%v want 0.20 (must match uuid-222 only)", fee)
		}
	})
}

// TestPollFill_ReturnsZeroWhenClientIDNotFound — synthetic response with 3
// fills, none matching. pollFill returns size=0 (caller's loop will retry or
// time out after the budget; we don't error on a single empty poll because
// the indexer can lag).
func TestPollFill_ReturnsZeroWhenClientIDNotFound(t *testing.T) {
	idx := &fakeIndexer{
		fillsBody: fillsBody(
			fakeFill{OrderID: "uuid-111", Size: "1.0", Price: "100", Fee: "0.10", CreatedAt: "2026-04-30T12:00:00.000Z"},
			fakeFill{OrderID: "uuid-222", Size: "2.0", Price: "200", Fee: "0.20", CreatedAt: "2026-04-30T12:00:01.000Z"},
			fakeFill{OrderID: "uuid-333", Size: "3.0", Price: "300", Fee: "0.30", CreatedAt: "2026-04-30T12:00:02.000Z"},
		),
		ordersBody: ordersBody(
			fakeOrder{UUID: "uuid-111", ClientID: "111", Ticker: "ETH-USD", ClobPairID: 1},
			fakeOrder{UUID: "uuid-222", ClientID: "222", Ticker: "ETH-USD", ClobPairID: 1},
			fakeOrder{UUID: "uuid-333", ClientID: "333", Ticker: "ETH-USD", ClobPairID: 1},
		),
	}
	srv := httptest.NewServer(idx.handler())
	defer srv.Close()

	withFakeIndexer(t, srv, func() {
		c := NewDYDXClient("dydx1abc", 0, "", mustZapNop())
		// /v4/orders has no entry for clientId=999 → resolveOrderUUID returns
		// "" (order not yet visible) → pollFill returns size=0 without error.
		size, _, _, err := c.pollFill(context.Background(), "ETH-USD", "999-not-present", nil)
		if err != nil {
			t.Fatalf("pollFill: unexpected error %v", err)
		}
		if size != 0 {
			t.Errorf("size=%v want 0 (no order matches clientId=999)", size)
		}
	})

	// And: empty expectedClientID is rejected outright (T-101 guard).
	withFakeIndexer(t, srv, func() {
		c := NewDYDXClient("dydx1abc", 0, "", mustZapNop())
		if _, _, _, err := c.pollFill(context.Background(), "ETH-USD", "", nil); err == nil {
			t.Errorf("expected error when expectedClientID is empty")
		}
	})
}

// TestResolveOrderUUID_FiltersByMarket — /v4/orders returns several orders
// across different markets sharing the same clientId pattern. resolveOrderUUID
// must filter by ticker too: a clientId that exists for BTC-USD must NOT be
// matched when polling ETH-USD.
//
// (Real-world: dYdX uses int32 clientIds so the same value can recur across
// markets/sessions; address+subaccount narrows it but ticker is still needed.)
func TestResolveOrderUUID_FiltersByMarket(t *testing.T) {
	idx := &fakeIndexer{
		ordersBody: ordersBody(
			fakeOrder{UUID: "uuid-eth", ClientID: "555", Ticker: "ETH-USD", ClobPairID: 1},
			fakeOrder{UUID: "uuid-btc", ClientID: "555", Ticker: "BTC-USD", ClobPairID: 0},
		),
	}
	srv := httptest.NewServer(idx.handler())
	defer srv.Close()

	withFakeIndexer(t, srv, func() {
		c := NewDYDXClient("dydx1abc", 0, "", mustZapNop())
		uuid, err := c.resolveOrderUUID(context.Background(), "ETH-USD", "555", nil)
		if err != nil {
			t.Fatalf("resolveOrderUUID: %v", err)
		}
		if uuid != "uuid-eth" {
			t.Errorf("uuid=%q want uuid-eth (ticker filter must reject BTC-USD)", uuid)
		}
	})
}

// TestPlaceMarketOrder_PassesClientIDToPollFill — end-to-end check that the
// clientId returned by the relay flows through to /v4/orders for UUID
// resolution and then to /v4/fills for matching. Verifies the polled response
// is matched by the resolved UUID, NOT by the latest row.
func TestPlaceMarketOrder_PassesClientIDToPollFill(t *testing.T) {
	const relayCID = "9999"
	const relayUUID = "uuid-9999"
	idx := &fakeIndexer{
		fillsBody: fillsBody(
			// Decoy: a more recent fill with a DIFFERENT orderId UUID. The old
			// recency-based code would have returned this one and corrupted
			// FilledSize / FilledPrice. The fix requires the row to match
			// relayUUID (resolved from relayCID via /v4/orders).
			fakeFill{OrderID: "uuid-decoy", Size: "5.0", Price: "9999", Fee: "5.0", CreatedAt: "2026-04-30T12:00:10.000Z"},
			fakeFill{OrderID: relayUUID, Size: "0.5", Price: "2000", Fee: "0.10", CreatedAt: "2026-04-30T12:00:00.000Z"},
		),
		ordersBody: ordersBody(
			fakeOrder{UUID: "uuid-decoy", ClientID: "decoy", Ticker: "ETH-USD", ClobPairID: 1},
			fakeOrder{UUID: relayUUID, ClientID: relayCID, Ticker: "ETH-USD", ClobPairID: 1},
		),
	}
	idxSrv := httptest.NewServer(idx.handler())
	defer idxSrv.Close()

	relay := &fakeRelay{
		respondFn: func(_ []byte) (int, string) {
			return 200, fmt.Sprintf(
				`{"order_id":%q,"client_id":%q,"clob_pair_id":1,"status":"submitted","filled_size":0,"filled_price":0}`,
				relayCID, relayCID,
			)
		},
	}
	relaySrv := httptest.NewServer(relay.handler())
	defer relaySrv.Close()

	withFakeIndexer(t, idxSrv, func() {
		c := NewDYDXClient("dydx1abc", 0, relaySrv.URL, mustZapNop())
		res, err := c.PlaceMarketOrder(context.Background(), MarketOrder{
			Symbol:   "ETH-USD",
			Side:     SideBuy,
			Size:     0.5,
			ClientID: "funding-arb-42-long",
		})
		if err != nil {
			t.Fatalf("PlaceMarketOrder: %v", err)
		}
		if res.FilledSize != 0.5 {
			t.Errorf("FilledSize=%v want 0.5 (matched by resolved UUID, not by recency)", res.FilledSize)
		}
		if res.FilledPrice != 2000 {
			t.Errorf("FilledPrice=%v want 2000 (matched by resolved UUID, not by recency)", res.FilledPrice)
		}
		if res.Status != "filled" {
			t.Errorf("Status=%q want filled", res.Status)
		}
	})

	// Sanity check: relay was called once with the user-supplied client_id.
	if got := len(relay.bodies); got != 1 {
		t.Fatalf("relay called %d times, want 1", got)
	}
	var relayReq map[string]interface{}
	if err := json.Unmarshal(relay.bodies[0], &relayReq); err != nil {
		t.Fatalf("parse relay request: %v", err)
	}
	if relayReq["client_id"] != "funding-arb-42-long" {
		t.Errorf("relay client_id=%v want funding-arb-42-long", relayReq["client_id"])
	}
}

// TestPlaceMarketOrder_ConcurrentOrdersDontCrossAttribute — two orders on the
// same market with different clientIds (A and B). The indexer returns BOTH
// fills in every response. Each call's polling must return its own fill,
// proving cross-attribution is no longer possible.
func TestPlaceMarketOrder_ConcurrentOrdersDontCrossAttribute(t *testing.T) {
	const cidA = "AAA111"
	const cidB = "BBB222"
	const uuidA = "uuid-AAA"
	const uuidB = "uuid-BBB"

	// Indexer returns both fills regardless of which client polls. Sizes and
	// prices differ so cross-attribution would be caught by either assertion.
	idx := &fakeIndexer{
		fillsBody: fillsBody(
			fakeFill{OrderID: uuidA, Size: "0.10", Price: "1000", Fee: "0.05", CreatedAt: "2026-04-30T12:00:00.000Z"},
			fakeFill{OrderID: uuidB, Size: "0.20", Price: "2000", Fee: "0.10", CreatedAt: "2026-04-30T12:00:01.000Z"},
		),
		ordersBody: ordersBody(
			fakeOrder{UUID: uuidA, ClientID: cidA, Ticker: "ETH-USD", ClobPairID: 1},
			fakeOrder{UUID: uuidB, ClientID: cidB, Ticker: "ETH-USD", ClobPairID: 1},
		),
	}
	idxSrv := httptest.NewServer(idx.handler())
	defer idxSrv.Close()

	// Relay returns whichever client_id is in the next slot. We synthesize a
	// dispatcher that alternates between cidA and cidB based on call count.
	var callIdx int
	var mu sync.Mutex
	relay := &fakeRelay{
		respondFn: func(_ []byte) (int, string) {
			mu.Lock()
			defer mu.Unlock()
			cid := cidA
			if callIdx%2 == 1 {
				cid = cidB
			}
			callIdx++
			return 200, fmt.Sprintf(
				`{"order_id":%q,"client_id":%q,"clob_pair_id":1,"status":"submitted","filled_size":0,"filled_price":0}`,
				cid, cid,
			)
		},
	}
	relaySrv := httptest.NewServer(relay.handler())
	defer relaySrv.Close()

	withFakeIndexer(t, idxSrv, func() {
		c := NewDYDXClient("dydx1abc", 0, relaySrv.URL, mustZapNop())
		ctx := context.Background()

		// First order → relay returns cidA.
		resA, err := c.PlaceMarketOrder(ctx, MarketOrder{
			Symbol: "ETH-USD", Side: SideBuy, Size: 0.10, ClientID: "open-A",
		})
		if err != nil {
			t.Fatalf("order A: %v", err)
		}
		if resA.FilledSize != 0.10 || resA.FilledPrice != 1000 {
			t.Errorf("order A got size=%v price=%v want 0.10/1000 (cross-attribution!)",
				resA.FilledSize, resA.FilledPrice)
		}

		// Second order → relay returns cidB. Indexer still has both fills;
		// polling MUST pick B's row, not A's.
		resB, err := c.PlaceMarketOrder(ctx, MarketOrder{
			Symbol: "ETH-USD", Side: SideSell, Size: 0.20, ClientID: "open-B",
		})
		if err != nil {
			t.Fatalf("order B: %v", err)
		}
		if resB.FilledSize != 0.20 || resB.FilledPrice != 2000 {
			t.Errorf("order B got size=%v price=%v want 0.20/2000 (cross-attribution!)",
				resB.FilledSize, resB.FilledPrice)
		}
	})
}

// TestPollFill_RetriesWhenOrderNotYetVisible — simulates indexer lag where the
// first /v4/orders call returns an empty array (order not yet propagated) and
// the second call returns the populated order. The first pollFill returns
// (0, nil) so the caller's polling loop can retry; the second pollFill resolves
// the UUID and returns the matching fill.
//
// T-122: this is the regression test for the realistic short-term-order
// indexer lag (1-5s typical). Without retry, executors race the indexer and
// fail open with "asymmetric fill".
func TestPollFill_RetriesWhenOrderNotYetVisible(t *testing.T) {
	const cid = "777"
	const uuid = "uuid-777"

	idx := &fakeIndexer{
		fillsBody: fillsBody(
			fakeFill{OrderID: uuid, Size: "0.078", Price: "2300.3", Fee: "0.07", CreatedAt: "2026-05-02T07:59:51.718Z"},
		),
		// First /orders call: empty array (lag). Second+: populated.
		ordersBodyFn: func(callIdx int) string {
			if callIdx == 0 {
				return `[]`
			}
			return ordersBody(fakeOrder{UUID: uuid, ClientID: cid, Ticker: "ETH-USD", ClobPairID: 1})
		},
	}
	srv := httptest.NewServer(idx.handler())
	defer srv.Close()

	withFakeIndexer(t, srv, func() {
		c := NewDYDXClient("dydx1abc", 0, "", mustZapNop())

		// First poll: indexer hasn't surfaced the order yet → size=0, no error.
		size, _, _, err := c.pollFill(context.Background(), "ETH-USD", cid, nil)
		if err != nil {
			t.Fatalf("first pollFill: unexpected error %v", err)
		}
		if size != 0 {
			t.Errorf("first pollFill size=%v want 0 (order not yet visible)", size)
		}

		// Second poll: indexer now has the order → UUID resolves → fill matches.
		size, price, fee, err := c.pollFill(context.Background(), "ETH-USD", cid, nil)
		if err != nil {
			t.Fatalf("second pollFill: %v", err)
		}
		if size != 0.078 {
			t.Errorf("second pollFill size=%v want 0.078", size)
		}
		if price != 2300.3 {
			t.Errorf("second pollFill price=%v want 2300.3", price)
		}
		if fee != 0.07 {
			t.Errorf("second pollFill fee=%v want 0.07", fee)
		}
	})
}

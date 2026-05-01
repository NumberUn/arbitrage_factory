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
type fakeFill struct {
	ClientID   string
	OrderID    string
	Size       string
	Price      string
	Fee        string
	CreatedAt  string
	ClobPairID int
}

// fillsBody renders the indexer /v4/fills response shape.
func fillsBody(fills ...fakeFill) string {
	rows := make([]string, 0, len(fills))
	for _, f := range fills {
		rows = append(rows, fmt.Sprintf(
			`{"size":%q,"price":%q,"fee":%q,"createdAt":%q,"clientId":%q,"orderId":%q,"clobPairId":%d}`,
			f.Size, f.Price, f.Fee, f.CreatedAt, f.ClientID, f.OrderID, f.ClobPairID,
		))
	}
	return `{"fills":[` + strings.Join(rows, ",") + `]}`
}

// fakeIndexer captures /v4/fills queries and returns canned responses keyed by
// (address, subaccount, market). Use perAddrMarket to vary responses per call
// — useful for the concurrent-orders test.
type fakeIndexer struct {
	mu          sync.Mutex
	calls       []string
	defaultBody string
	perKey      map[string]string // key="address|subaccount|market" → body
}

func (f *fakeIndexer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.calls = append(f.calls, r.URL.RequestURI())
		// Path looks like /fills?address=...&subaccountNumber=0&market=ETH-USD&marketType=PERPETUAL&limit=20
		q := r.URL.Query()
		key := q.Get("address") + "|" + q.Get("subaccountNumber") + "|" + q.Get("market")
		body := f.defaultBody
		if b, ok := f.perKey[key]; ok {
			body = b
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

// TestPollFill_FiltersByClientID — synthetic indexer response with 3 fills
// (different clientIds). Polling for one specific clientId returns ONLY that
// row's size/price/fee.
func TestPollFill_FiltersByClientID(t *testing.T) {
	idx := &fakeIndexer{
		defaultBody: fillsBody(
			fakeFill{ClientID: "111", OrderID: "111", Size: "1.0", Price: "100", Fee: "0.10", CreatedAt: "2026-04-30T12:00:00.000Z", ClobPairID: 1},
			fakeFill{ClientID: "222", OrderID: "222", Size: "2.0", Price: "200", Fee: "0.20", CreatedAt: "2026-04-30T12:00:01.000Z", ClobPairID: 1},
			fakeFill{ClientID: "333", OrderID: "333", Size: "3.0", Price: "300", Fee: "0.30", CreatedAt: "2026-04-30T12:00:02.000Z", ClobPairID: 1},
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
			t.Errorf("size=%v want 2.0 (must match clientId=222 only)", size)
		}
		if price != 200 {
			t.Errorf("price=%v want 200 (must match clientId=222 only)", price)
		}
		if fee != 0.20 {
			t.Errorf("fee=%v want 0.20 (must match clientId=222 only)", fee)
		}
	})
}

// TestPollFill_ReturnsZeroWhenClientIDNotFound — synthetic response with 3
// fills, none matching. pollFill returns size=0 (caller's loop will retry or
// time out after the budget; we don't error on a single empty poll because
// the indexer can lag).
func TestPollFill_ReturnsZeroWhenClientIDNotFound(t *testing.T) {
	idx := &fakeIndexer{
		defaultBody: fillsBody(
			fakeFill{ClientID: "111", OrderID: "111", Size: "1.0", Price: "100", Fee: "0.10", CreatedAt: "2026-04-30T12:00:00.000Z", ClobPairID: 1},
			fakeFill{ClientID: "222", OrderID: "222", Size: "2.0", Price: "200", Fee: "0.20", CreatedAt: "2026-04-30T12:00:01.000Z", ClobPairID: 1},
			fakeFill{ClientID: "333", OrderID: "333", Size: "3.0", Price: "300", Fee: "0.30", CreatedAt: "2026-04-30T12:00:02.000Z", ClobPairID: 1},
		),
	}
	srv := httptest.NewServer(idx.handler())
	defer srv.Close()

	withFakeIndexer(t, srv, func() {
		c := NewDYDXClient("dydx1abc", 0, "", mustZapNop())
		size, _, _, err := c.pollFill(context.Background(), "ETH-USD", "999-not-present", nil)
		if err != nil {
			t.Fatalf("pollFill: unexpected error %v", err)
		}
		if size != 0 {
			t.Errorf("size=%v want 0 (no fill matches clientId=999)", size)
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

// TestPlaceMarketOrder_PassesClientIDToPollFill — end-to-end check that the
// clientId returned by the relay flows through to the indexer fills filter.
// Verifies the polled response is matched by the relay-issued clientId, NOT
// the latest row.
func TestPlaceMarketOrder_PassesClientIDToPollFill(t *testing.T) {
	const relayCID = "9999"
	idx := &fakeIndexer{
		defaultBody: fillsBody(
			// Decoy: a more recent fill with a DIFFERENT clientId. The old
			// recency-based code would have returned this one and corrupted
			// FilledSize / FilledPrice. The fix requires the row to match
			// relayCID.
			fakeFill{ClientID: "decoy", OrderID: "decoy", Size: "5.0", Price: "9999", Fee: "5.0", CreatedAt: "2026-04-30T12:00:10.000Z", ClobPairID: 1},
			fakeFill{ClientID: relayCID, OrderID: relayCID, Size: "0.5", Price: "2000", Fee: "0.10", CreatedAt: "2026-04-30T12:00:00.000Z", ClobPairID: 1},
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
			t.Errorf("FilledSize=%v want 0.5 (matched by clientId, not by recency)", res.FilledSize)
		}
		if res.FilledPrice != 2000 {
			t.Errorf("FilledPrice=%v want 2000 (matched by clientId, not by recency)", res.FilledPrice)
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

	// Indexer returns both fills regardless of which client polls. Sizes and
	// prices differ so cross-attribution would be caught by either assertion.
	idx := &fakeIndexer{
		defaultBody: fillsBody(
			fakeFill{ClientID: cidA, OrderID: cidA, Size: "0.10", Price: "1000", Fee: "0.05", CreatedAt: "2026-04-30T12:00:00.000Z", ClobPairID: 1},
			fakeFill{ClientID: cidB, OrderID: cidB, Size: "0.20", Price: "2000", Fee: "0.10", CreatedAt: "2026-04-30T12:00:01.000Z", ClobPairID: 1},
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

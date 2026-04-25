//go:build integration
// +build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"go.uber.org/zap"
)

// dydxTestEnv holds shared config for all dYdX integration tests.
type dydxTestEnv struct {
	address  string
	relayURL string
	client   *DYDXClient
	log      *zap.Logger
}

func newDYDXTestEnv(t *testing.T) *dydxTestEnv {
	t.Helper()

	address := os.Getenv("DYDX_ADDRESS")
	if address == "" {
		address = "dydx10m8xvnw0uxxjq3e8m3m8jwqjjzkx086k8httrh"
	}

	relayURL := os.Getenv("DYDX_RELAY_URL")
	if relayURL == "" {
		relayURL = "http://localhost:3100"
	}

	log, err := zap.NewDevelopment()
	if err != nil {
		t.Fatalf("failed to create logger: %v", err)
	}

	client := NewDYDXClient(address, 0, relayURL, 5.0, nil, log)

	return &dydxTestEnv{
		address:  address,
		relayURL: relayURL,
		client:   client,
		log:      log,
	}
}

// TestDYDXRelayHealth tests GET /health on the relay service.
func TestDYDXRelayHealth(t *testing.T) {
	env := newDYDXTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	url := env.relayURL + "/health"
	t.Logf("[DYDX] GET %s", url)

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("relay health request failed: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}

	t.Logf("[DYDX] relay health status_code=%d", resp.StatusCode)
	t.Logf("[DYDX] relay health body: %s", string(body))

	if resp.StatusCode != 200 {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	// Parse and verify address if present
	var healthResp map[string]interface{}
	if err := json.Unmarshal(body, &healthResp); err == nil {
		if addr, ok := healthResp["address"]; ok {
			t.Logf("[DYDX] relay address: %v", addr)
			if addrStr, ok := addr.(string); ok && addrStr != env.address {
				t.Logf("[DYDX] WARNING: relay address %q != expected %q", addrStr, env.address)
			}
		}
	}
}

// TestDYDXGetBalance tests the indexer balance query.
func TestDYDXGetBalance(t *testing.T) {
	env := newDYDXTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Logf("[DYDX] querying balance for address=%s subaccount=0", env.address)

	balance, err := env.client.GetBalance(ctx, "USDC")
	if err != nil {
		t.Fatalf("GetBalance failed: %v", err)
	}

	t.Logf("[DYDX] balance: currency=%s total=%.4f available=%.4f",
		balance.Currency, balance.Total, balance.Available)

	if balance.Total <= 0 {
		t.Logf("[DYDX] WARNING: total balance is zero or negative (%.4f)", balance.Total)
	}
}

// TestDYDXGetPositions tests the indexer positions query.
func TestDYDXGetPositions(t *testing.T) {
	env := newDYDXTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Logf("[DYDX] querying positions for address=%s subaccount=0", env.address)

	positions, err := env.client.GetPositions(ctx)
	if err != nil {
		t.Fatalf("GetPositions failed: %v", err)
	}

	t.Logf("[DYDX] found %d positions", len(positions))
	for i, p := range positions {
		t.Logf("[DYDX] position[%d]: symbol=%s side=%s size=%.6f entry_price=%.4f unrealized_pnl=%.4f",
			i, p.Symbol, string(p.Side), p.Size, p.EntryPrice, p.UnrealizedPnL)
	}
}

// TestDYDXPlaceMarketOrder is the main test. It places a small SOL-USD market buy,
// monitors fill polling, checks positions, then closes with a market sell.
func TestDYDXPlaceMarketOrder(t *testing.T) {
	env := newDYDXTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Step 1: Get initial balance
	t.Logf("[DYDX] === Step 1: Get initial balance ===")
	initialBalance, err := env.client.GetBalance(ctx, "USDC")
	if err != nil {
		t.Fatalf("GetBalance (initial) failed: %v", err)
	}
	t.Logf("[DYDX] initial balance: total=%.4f available=%.4f",
		initialBalance.Total, initialBalance.Available)

	// Step 2: Get initial positions
	t.Logf("[DYDX] === Step 2: Get initial positions ===")
	initialPositions, err := env.client.GetPositions(ctx)
	if err != nil {
		t.Fatalf("GetPositions (initial) failed: %v", err)
	}
	t.Logf("[DYDX] initial positions count=%d", len(initialPositions))
	for _, p := range initialPositions {
		t.Logf("[DYDX]   %s side=%s size=%.6f", p.Symbol, string(p.Side), p.Size)
	}

	// Step 3: Place market buy 0.1 SOL-USD with IOC
	t.Logf("[DYDX] === Step 3: Place market BUY 0.1 SOL-USD (IOC) ===")
	clientID := fmt.Sprintf("inttest_buy_%d", time.Now().UnixMilli())
	buyReq := OrderRequest{
		Symbol:      "SOL-USD",
		Side:        SideBuy,
		Type:        OrderTypeMarket,
		Size:        0.1,
		TimeInForce: TifIOC,
		ClientID:    clientID,
	}
	t.Logf("[DYDX] order request: symbol=%s side=%s type=%s size=%.1f tif=%s client_id=%s",
		buyReq.Symbol, string(buyReq.Side), string(buyReq.Type), buyReq.Size,
		string(buyReq.TimeInForce), buyReq.ClientID)

	// Place order and capture relay response details
	buyStart := time.Now()
	buyResult, err := env.client.PlaceOrder(ctx, buyReq)
	buyDuration := time.Since(buyStart)
	if err != nil {
		t.Fatalf("PlaceOrder (buy) failed after %v: %v", buyDuration, err)
	}

	// Step 4: Log everything
	t.Logf("[DYDX] === Step 4: Order result ===")
	t.Logf("[DYDX] buy order placed in %v", buyDuration)
	t.Logf("[DYDX] result: order_id=%s status=%s", buyResult.OrderID, buyResult.Status)
	t.Logf("[DYDX] result: filled_size=%.6f filled_price=%.4f fee=%.6f",
		buyResult.FilledSize, buyResult.FilledPrice, buyResult.Fee)
	t.Logf("[DYDX] result: symbol=%s side=%s client_id=%s",
		buyResult.Symbol, string(buyResult.Side), buyResult.ClientID)
	t.Logf("[DYDX] result: raw_json=%s", buyResult.RawJSON)

	// Step 5: Wait 5 seconds for chain confirmation and indexer sync
	t.Logf("[DYDX] === Step 5: Wait 5 seconds for indexer sync ===")
	time.Sleep(5 * time.Second)

	// Step 6: Get positions again
	t.Logf("[DYDX] === Step 6: Check positions after buy ===")
	postBuyPositions, err := env.client.GetPositions(ctx)
	if err != nil {
		t.Logf("[DYDX] WARNING: GetPositions (post-buy) failed: %v", err)
	} else {
		t.Logf("[DYDX] post-buy positions count=%d", len(postBuyPositions))
		foundSOL := false
		for _, p := range postBuyPositions {
			t.Logf("[DYDX]   %s side=%s size=%.6f entry=%.4f pnl=%.4f",
				p.Symbol, string(p.Side), p.Size, p.EntryPrice, p.UnrealizedPnL)
			if p.Symbol == "SOL-USD" {
				foundSOL = true
			}
		}
		if !foundSOL {
			t.Logf("[DYDX] WARNING: no SOL-USD position found after buy (may not have filled)")
		}
	}

	// Step 7: Close position with market sell 0.1 SOL-USD reduce_only
	t.Logf("[DYDX] === Step 7: Close position (market SELL 0.1 SOL-USD reduce_only) ===")
	sellClientID := fmt.Sprintf("inttest_sell_%d", time.Now().UnixMilli())
	sellReq := OrderRequest{
		Symbol:      "SOL-USD",
		Side:        SideSell,
		Type:        OrderTypeMarket,
		Size:        0.1,
		TimeInForce: TifIOC,
		ReduceOnly:  true,
		ClientID:    sellClientID,
	}
	t.Logf("[DYDX] sell request: symbol=%s side=%s type=%s size=%.1f tif=%s reduce_only=%v client_id=%s",
		sellReq.Symbol, string(sellReq.Side), string(sellReq.Type), sellReq.Size,
		string(sellReq.TimeInForce), sellReq.ReduceOnly, sellReq.ClientID)

	sellStart := time.Now()
	sellResult, err := env.client.PlaceOrder(ctx, sellReq)
	sellDuration := time.Since(sellStart)
	if err != nil {
		t.Logf("[DYDX] WARNING: PlaceOrder (sell/close) failed after %v: %v", sellDuration, err)
		t.Logf("[DYDX] Position may still be open - check manually")
	} else {
		t.Logf("[DYDX] sell order placed in %v", sellDuration)
		t.Logf("[DYDX] sell result: order_id=%s status=%s", sellResult.OrderID, sellResult.Status)
		t.Logf("[DYDX] sell result: filled_size=%.6f filled_price=%.4f fee=%.6f",
			sellResult.FilledSize, sellResult.FilledPrice, sellResult.Fee)
		t.Logf("[DYDX] sell result: raw_json=%s", sellResult.RawJSON)
	}

	// Wait for indexer to sync
	time.Sleep(3 * time.Second)

	// Step 8: Get final balance and compare
	t.Logf("[DYDX] === Step 8: Final balance comparison ===")
	finalBalance, err := env.client.GetBalance(ctx, "USDC")
	if err != nil {
		t.Logf("[DYDX] WARNING: GetBalance (final) failed: %v", err)
	} else {
		t.Logf("[DYDX] final balance: total=%.4f available=%.4f",
			finalBalance.Total, finalBalance.Available)
		t.Logf("[DYDX] balance delta: total=%.4f available=%.4f",
			finalBalance.Total-initialBalance.Total,
			finalBalance.Available-initialBalance.Available)
	}

	// Final position check
	finalPositions, err := env.client.GetPositions(ctx)
	if err != nil {
		t.Logf("[DYDX] WARNING: GetPositions (final) failed: %v", err)
	} else {
		t.Logf("[DYDX] final positions count=%d", len(finalPositions))
		for _, p := range finalPositions {
			t.Logf("[DYDX]   %s side=%s size=%.6f", p.Symbol, string(p.Side), p.Size)
		}
	}
}

// TestDYDXIndexerFills directly queries the fills endpoint for debugging.
func TestDYDXIndexerFills(t *testing.T) {
	env := newDYDXTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	markets := []string{"SOL-USD", "ETH-USD", "BTC-USD"}

	for _, market := range markets {
		t.Logf("[DYDX] === Fills for %s ===", market)

		path := fmt.Sprintf("/fills?address=%s&subaccountNumber=0&market=%s&marketType=PERPETUAL&limit=5", env.address, market)
		url := "https://indexer.dydx.trade/v4" + path
		t.Logf("[DYDX] GET %s", url)

		req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			t.Logf("[DYDX] create request failed: %v", err)
			continue
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Logf("[DYDX] request failed: %v", err)
			continue
		}

		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Logf("[DYDX] read body failed: %v", err)
			continue
		}

		t.Logf("[DYDX] status=%d", resp.StatusCode)
		t.Logf("[DYDX] raw response: %s", string(body))

		// Parse and display fills in a readable format
		var fillsResp struct {
			Fills []struct {
				ID        string `json:"id"`
				Side      string `json:"side"`
				Size      string `json:"size"`
				Price     string `json:"price"`
				Type      string `json:"type"`
				CreatedAt string `json:"createdAt"`
				OrderID   string `json:"orderId"`
			} `json:"fills"`
		}
		if err := json.Unmarshal(body, &fillsResp); err != nil {
			t.Logf("[DYDX] parse fills failed: %v", err)
			continue
		}

		t.Logf("[DYDX] %s: %d fills returned", market, len(fillsResp.Fills))
		for i, f := range fillsResp.Fills {
			t.Logf("[DYDX]   fill[%d]: side=%s size=%s price=%s type=%s created=%s order_id=%s",
				i, f.Side, f.Size, f.Price, f.Type, f.CreatedAt, f.OrderID)
		}
	}
}

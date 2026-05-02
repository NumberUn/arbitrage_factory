package main

import (
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Unit tests for the daily-report-runner.
//
// No DB or HTTP — all tests exercise pure logic (pair grouping + HTML render).
// Style mirrors trader/safety_net_test.go: hand-rolled fixtures, no mock
// framework. The SQL itself is NOT tested here — it requires a live DB and
// is verified during the deploy smoke-test (T-088a).
// =============================================================================

// TestDailyRunner_PairEnumeration verifies that groupPairsByNormalized
// correctly groups multi-quote variants of the same base under one normalized
// pair, keyed by exchange. This is the input to the cross-exchange combo loop.
func TestDailyRunner_PairEnumeration(t *testing.T) {
	a := NewDailyAnalyzer(nil, zap.NewNop())

	pairs := []activePair{
		// Two USDT variants on different exchanges → both normalize to BTC/$
		{ExchID: 1, ExchName: "Binance", Pair: "BTC/USDT", MarketType: "SPOT"},
		{ExchID: 2, ExchName: "MEXC", Pair: "BTC/USDT", MarketType: "PERP"},
		// USD variant — different exchange, same normalized
		{ExchID: 3, ExchName: "BitMEX", Pair: "BTC/USD", MarketType: "PERP"},
		// Different base, only one exchange — should be its own bucket
		{ExchID: 1, ExchName: "Binance", Pair: "ETH/USDT", MarketType: "SPOT"},
		// ETH/BTC — non-stablecoin quote, stays as-is
		{ExchID: 1, ExchName: "Binance", Pair: "ETH/BTC", MarketType: "SPOT"},
	}

	groups := a.groupPairsByNormalized(pairs)

	// Three normalized pairs: BTC/$, ETH/$, ETH/BTC
	if len(groups) != 3 {
		t.Fatalf("expected 3 normalized pair groups, got %d: %v", len(groups), keysOf(groups))
	}

	btc, ok := groups["BTC/$"]
	if !ok {
		t.Fatalf("expected BTC/$ group, got: %v", keysOf(groups))
	}
	// 3 distinct exchanges should be represented under BTC/$
	if len(btc) != 3 {
		t.Fatalf("expected 3 exchanges under BTC/$, got %d: %v", len(btc), keysOf2(btc))
	}
	if _, ok := btc["Binance"]; !ok {
		t.Fatalf("expected Binance under BTC/$")
	}
	if _, ok := btc["MEXC"]; !ok {
		t.Fatalf("expected MEXC under BTC/$")
	}
	if _, ok := btc["BitMEX"]; !ok {
		t.Fatalf("expected BitMEX under BTC/$")
	}

	// ETH/$ should have only one exchange — not eligible for cross-exchange
	if eth := groups["ETH/$"]; len(eth) != 1 {
		t.Fatalf("expected 1 exchange under ETH/$, got %d", len(eth))
	}

	// ETH/BTC must keep its non-stablecoin quote
	if _, ok := groups["ETH/BTC"]; !ok {
		t.Fatalf("expected ETH/BTC group; normalization must not strip non-stable quote")
	}
}

// TestDailyRunner_HTMLRender_NonEmpty verifies the HTML is generated, contains
// the expected report-type marker, and reflects the supplied opportunity counts.
func TestDailyRunner_HTMLRender_NonEmpty(t *testing.T) {
	report := &HourlyReport{
		Location:    "Tokyo",
		PeriodStart: time.Date(2026, 4, 27, 0, 0, 0, 0, time.UTC),
		PeriodEnd:   time.Date(2026, 4, 28, 0, 0, 0, 0, time.UTC),
		ReportType:  "Daily",
		Quality: []DataQualityRow{
			{ExchangeName: "Binance", MarketType: "SPOT", Snapshots: 1_200_000, Pairs: 50, GapSeconds: 0, StalePairs: 0, LatencyP50Us: 8000},
			{ExchangeName: "BitMEX", MarketType: "PERP", Snapshots: 800_000, Pairs: 20, GapSeconds: 30, StalePairs: 1, LatencyP50Us: 12000},
		},
		Opportunities: []ArbOpportunity{
			{
				NormPair:      "BTC/$",
				ExchAName:     "Binance",
				ExchAMarket:   "SPOT",
				ExchAPair:     "BTC/USDT",
				ExchBName:     "BitMEX",
				ExchBMarket:   "PERP",
				ExchBPair:     "BTC/USD",
				SpreadABMean:  25,
				SpreadABMax:   60,
				SpreadABCount: 3600,
				NetAB:         12,
				SpreadBAMean:  -5,
				NetBA:         -18,
				AvgDepthAUSD:  50000,
				AvgDepthBUSD:  60000,
				MinDepthUSD:   50000,
				TotalMatched:  86000,
				HedgeType:     "SPOT↔PERP",
				Bidirectional: false,
			},
		},
		TotalPairsAnalyzed: 1,
	}

	html := GenerateScoutHTMLReport(report)

	// Sanity: non-empty, contains the Daily marker and the period
	if len(html) < 1000 {
		t.Fatalf("rendered HTML is too short (%d bytes); template likely failed", len(html))
	}
	mustContain(t, html, "Scout Arb Report — Daily")
	mustContain(t, html, "2026-04-27 00:00 — 2026-04-28 00:00 UTC")
	// The opportunity count appears in the big-number element
	mustContain(t, html, `<span class="big-number">1</span>`)
	// Pair label rendered in normalized form
	mustContain(t, html, "BTC/$")
	// Data quality rows present
	mustContain(t, html, "Binance")
	mustContain(t, html, "BitMEX")
	// Top-3 card has the +0.120% net spread (12 bps → 0.120%)
	mustContain(t, html, "+0.120%")
	// HTML structural anchors
	mustContain(t, html, "<table class=\"data-table\">")
	mustContain(t, html, "</html>")
}

// TestDailyRunner_HTMLRender_Empty verifies rendering with no opportunities
// and no quality rows still produces valid HTML and shows the empty-state copy.
func TestDailyRunner_HTMLRender_Empty(t *testing.T) {
	report := &HourlyReport{
		Location:           "",
		PeriodStart:        time.Date(2026, 4, 27, 0, 0, 0, 0, time.UTC),
		PeriodEnd:          time.Date(2026, 4, 28, 0, 0, 0, 0, time.UTC),
		ReportType:         "Daily",
		Quality:            nil,
		Opportunities:      nil,
		TotalPairsAnalyzed: 0,
	}

	// Must not panic.
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("HTML render panicked on empty report: %v", r)
		}
	}()
	html := GenerateScoutHTMLReport(report)

	if len(html) < 500 {
		t.Fatalf("rendered HTML is too short (%d bytes) for empty report", len(html))
	}
	// Header still says Daily
	mustContain(t, html, "Scout Arb Report — Daily")
	// Big number is zero
	mustContain(t, html, `<span class="big-number">0</span>`)
	// Empty-state copy for opportunities + quality
	mustContain(t, html, "No profitable opportunities in this period.")
	mustContain(t, html, "No data quality rows")
	// Empty-state copy for round-trip
	mustContain(t, html, "No round-trip only opportunities")
	// Empty-state copy for warnings
	mustContain(t, html, "No warnings")
	// Default location string
	mustContain(t, html, "Unknown")
	// Closing tag — template completed
	mustContain(t, html, "</html>")
}

// ── tiny helpers ────────────────────────────────────────────────────────────

func mustContain(t *testing.T, haystack, needle string) {
	t.Helper()
	if !strings.Contains(haystack, needle) {
		t.Errorf("expected HTML to contain %q (not found)", needle)
	}
}

func keysOf(m map[string]map[string][]activePair) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func keysOf2(m map[string][]activePair) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

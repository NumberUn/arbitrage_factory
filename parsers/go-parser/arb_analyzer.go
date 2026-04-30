package main

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// =============================================================================
// Data Structures for Arbitrage Analysis
// =============================================================================

// DataQualityRow represents metrics for a single exchange+market_type
type DataQualityRow struct {
	ExchangeName string
	MarketType   string
	Snapshots    int64
	Pairs        int
	GapSeconds   int   // seconds with no data out of 3600
	StalePairs   int   // pairs with no update in last 60s
	LatencyP50Us int64 // 0 means no real latency data
}

// ArbOpportunity represents a cross-exchange arbitrage opportunity
type ArbOpportunity struct {
	NormPair       string  // "BTC/$"
	ExchAName      string
	ExchAMarket    string  // "SPOT" or "PERP"
	ExchAPair      string  // original pair "BTC/USDT"
	ExchAFee       float64 // taker fee bps
	ExchBName      string
	ExchBMarket    string
	ExchBPair      string  // original pair "BTC/USD"
	ExchBFee       float64

	// A→B direction (sell A bid, buy B ask)
	SpreadABMean   float64 // gross spread bps
	SpreadABMax    float64
	SpreadABCount  int // how many seconds had this spread > 0
	NetAB          float64 // after fees

	// B→A direction
	SpreadBAMean   float64
	SpreadBAMax    float64
	SpreadBACount  int
	NetBA          float64

	// T-095: AVG(spread) computed ONLY over buckets where spread > 0.
	// "Mean width during active periods" — true profitability signal.
	// SpreadABMean above dilutes when pair is open <5% of window (24h reports);
	// the renderer's validity filter uses NetABOpen / NetBAOpen so spiky pairs
	// don't get filtered out.
	SpreadABMeanOpen float64
	SpreadBAMeanOpen float64
	NetABOpen        float64
	NetBAOpen        float64

	// Depth
	AvgDepthAUSD   float64
	AvgDepthBUSD   float64
	MinDepthUSD    float64 // min(avg_depth_a, avg_depth_b)

	// Flags
	TotalMatched   int    // total 1-second buckets with data from both
	Bidirectional  bool   // net > 0 in BOTH directions
	QuoteMismatch  bool   // different quote assets (USDT vs USD)
	HedgeType      string // "PERP↔PERP" | "SPOT↔PERP" | "SPOT↔SPOT ⚠️"

	// Round-trip analysis: forward leg (net > 0) + reverse leg (may be net < 0)
	// "AB leads" = seconds where AB was profitable; we check if adding the reverse BA
	// in those same seconds still yields a positive round-trip.
	// This captures opportunities where one direction is strong enough to cover
	// a weak/negative reverse, expanding the set of viable arb pairs.
	RoundTripABNet   float64 // avg(spread_ab + spread_ba - 2*fees) when spread_ab > fees
	RoundTripBANet   float64 // avg(spread_ab + spread_ba - 2*fees) when spread_ba > fees
	RoundTripABCount int     // seconds where AB leg is profitable after fees
	RoundTripBACount int     // seconds where BA leg is profitable after fees
	AvgReverseLegAB  float64 // avg(spread_ba) when spread_ab > fees (the "weak" leg, often negative)
	AvgReverseLegBA  float64 // avg(spread_ab) when spread_ba > fees
	MaxReverseLegAB  float64 // best reverse spread_ba when AB leads (best closing moment)
	MaxReverseLegBA  float64 // best reverse spread_ab when BA leads
	RoundTripViable  bool    // true if round-trip net > 0 in either direction
}

// HourlyReport is the complete arbitrage analysis report
type HourlyReport struct {
	Location           string
	PeriodStart        time.Time
	PeriodEnd          time.Time
	Quality            []DataQualityRow
	Opportunities      []ArbOpportunity // sorted by best net spread desc
	TotalPairsAnalyzed int
	ServerLocation     string
	ReportType         string // "Hourly" or "Daily"
}

// ArbAnalyzer orchestrates hourly arbitrage analysis
type ArbAnalyzer struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

// =============================================================================
// Constructor
// =============================================================================

// NewArbAnalyzer creates a new arbitrage analyzer
func NewArbAnalyzer(pool *pgxpool.Pool, logger *zap.Logger) *ArbAnalyzer {
	return &ArbAnalyzer{
		pool:   pool,
		logger: logger,
	}
}

// =============================================================================
// Public API
// =============================================================================

// RunHourlyReport executes arbitrage analysis for the last full hour
func (a *ArbAnalyzer) RunHourlyReport(ctx context.Context) (*HourlyReport, error) {
	now := time.Now().UTC()
	periodEnd := now.Truncate(time.Hour)
	periodStart := periodEnd.Add(-time.Hour)
	return a.runReport(ctx, periodStart, periodEnd)
}

// RunDailyReport executes arbitrage analysis for the last full day (00:00-00:00 UTC)
func (a *ArbAnalyzer) RunDailyReport(ctx context.Context) (*HourlyReport, error) {
	now := time.Now().UTC()
	periodEnd := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	periodStart := periodEnd.Add(-24 * time.Hour)
	return a.runReport(ctx, periodStart, periodEnd)
}

// runReport is the common implementation for hourly and daily reports
func (a *ArbAnalyzer) runReport(ctx context.Context, periodStart, periodEnd time.Time) (*HourlyReport, error) {
	a.logger.Info("running arbitrage report",
		zap.Time("period_start", periodStart),
		zap.Time("period_end", periodEnd),
	)

	periodSeconds := int(periodEnd.Sub(periodStart).Seconds())

	// Always use 1-second buckets so daily is a true superset of hourly.
	// Coarser buckets (e.g. 5m) dilute spread spikes the same way AVG did pre-T-062:
	// within a 5-minute window the spread can flip sign many times, and MAX(bid)/MIN(ask)
	// over that bucket is not a "could-have-traded" measurement — it overstates available
	// spreads but understates the *frequency* of profitable seconds (one matched bucket
	// per 300s instead of up to 300). On daily windows this collapses near-zero,
	// which is why daily reports have shown 0 opportunities for weeks.
	// Daily 1s buckets cost more PG time; longer timeouts are applied below.
	bucketInterval := "1 second"
	isDaily := periodSeconds > 7200

	// Query data quality metrics
	// For daily reports, use last 1 hour for quality (proven fast on both servers)
	qualStart := periodStart
	qualPeriodSec := periodSeconds
	if isDaily {
		qualStart = periodEnd.Add(-1 * time.Hour)
		qualPeriodSec = 3600
	}
	quality, err := a.queryDataQuality(ctx, qualStart, periodEnd, qualPeriodSec)
	if err != nil {
		return nil, fmt.Errorf("query data quality: %w", err)
	}

	// Query arbitrage opportunities (non-fatal: send report with quality data even if this times out)
	opps, err := a.queryArbOpportunities(ctx, periodStart, periodEnd, bucketInterval, isDaily)
	if err != nil {
		a.logger.Warn("failed to query arb opportunities, report will have 0 opps",
			zap.Error(err),
			zap.String("bucket_interval", bucketInterval),
			zap.Int("period_seconds", periodSeconds),
		)
		opps = nil
	}

	// Sort opportunities by best net spread (max of AB/BA) descending
	sort.Slice(opps, func(i, j int) bool {
		netI := maxFloat64(opps[i].NetAB, opps[i].NetBA)
		netJ := maxFloat64(opps[j].NetAB, opps[j].NetBA)
		return netI > netJ
	})

	reportType := "Hourly"
	if isDaily { // > 2 hours means daily
		reportType = "Daily"
	}

	return &HourlyReport{
		Location:           "UTC",
		PeriodStart:        periodStart,
		PeriodEnd:          periodEnd,
		Quality:            quality,
		Opportunities:      opps,
		TotalPairsAnalyzed: countUniquePairs(opps),
		ServerLocation:     "UTC",
		ReportType:         reportType,
	}, nil
}

// =============================================================================
// Data Quality Query
// =============================================================================

func (a *ArbAnalyzer) queryDataQuality(ctx context.Context, start, end time.Time, periodSeconds int) ([]DataQualityRow, error) {
	// Use a timeout to prevent runaway queries on large datasets (daily = 7M+ rows)
	// 180s: Frankfurt has more exchanges → more data even in 6h window
	queryCtx, cancel := context.WithTimeout(ctx, 180*time.Second)
	defer cancel()

	// Query 1: main metrics (scans the period window — this is the heavy one)
	mainQuery := `
		SELECT
			e.name as exchange_name,
			os.market_type,
			COUNT(*) as snapshots,
			COUNT(DISTINCT os.pair) as pairs,
			GREATEST(0, $3 - EXTRACT(EPOCH FROM MAX(os.ts_local) - MIN(os.ts_local))::INT) as gap_seconds,
			COALESCE(AVG(os.latency_us) FILTER (WHERE os.latency_us > 0 AND os.latency_us < 1000000), 0)::BIGINT as lat_p50
		FROM orderbook_snapshots os
		JOIN exchanges e ON e.id = os.exchange_id
		WHERE os.ts_local >= $1 AND os.ts_local < $2
		  AND (os.latency_us < 10000000 OR os.latency_us = 0)
		GROUP BY e.name, os.market_type
		ORDER BY e.name, os.market_type
	`

	rows, err := a.pool.Query(queryCtx, mainQuery, start, end, periodSeconds)
	if err != nil {
		return nil, fmt.Errorf("query data quality: %w", err)
	}
	defer rows.Close()

	var results []DataQualityRow
	for rows.Next() {
		var dq DataQualityRow
		if err := rows.Scan(
			&dq.ExchangeName,
			&dq.MarketType,
			&dq.Snapshots,
			&dq.Pairs,
			&dq.GapSeconds,
			&dq.LatencyP50Us,
		); err != nil {
			return nil, fmt.Errorf("scan data quality row: %w", err)
		}
		results = append(results, dq)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("rows error: %w", err)
	}

	// Query 2: stale pairs — lightweight, only scans last 60s of data
	// Uses CTE to compute all_pairs (last 60s) and alive_pairs (last 1s),
	// then stale = all_pairs - alive_pairs per exchange+market_type
	windowStart := end.Add(-60 * time.Second)
	recentStart := end.Add(-1 * time.Second)

	staleQuery := `
		WITH all_pairs AS (
			SELECT exchange_id, market_type, pair
			FROM orderbook_snapshots
			WHERE ts_local >= $1 AND ts_local < $2
			GROUP BY exchange_id, market_type, pair
		),
		alive_pairs AS (
			SELECT exchange_id, market_type, pair
			FROM orderbook_snapshots
			WHERE ts_local >= $3 AND ts_local < $2
			GROUP BY exchange_id, market_type, pair
		)
		SELECT e.name, ap.market_type,
			COUNT(*) FILTER (WHERE lp.pair IS NULL) as stale_count
		FROM all_pairs ap
		JOIN exchanges e ON e.id = ap.exchange_id
		LEFT JOIN alive_pairs lp
			ON lp.exchange_id = ap.exchange_id
			AND lp.market_type = ap.market_type
			AND lp.pair = ap.pair
		GROUP BY e.name, ap.market_type
	`

	staleRows, err := a.pool.Query(queryCtx, staleQuery, windowStart, end, recentStart)
	if err != nil {
		// Non-fatal: stale data is nice-to-have, don't fail the whole report
		a.logger.Warn("failed to query stale pairs", zap.Error(err))
		return results, nil
	}
	defer staleRows.Close()

	staleMap := make(map[string]int) // "exchange|market_type" → count
	for staleRows.Next() {
		var exchName, marketType string
		var cnt int
		if err := staleRows.Scan(&exchName, &marketType, &cnt); err != nil {
			a.logger.Warn("failed to scan stale row", zap.Error(err))
			continue
		}
		staleMap[exchName+"|"+marketType] = cnt
	}

	// Merge stale counts into results
	for i := range results {
		key := results[i].ExchangeName + "|" + results[i].MarketType
		results[i].StalePairs = staleMap[key]
	}

	return results, nil
}

// =============================================================================
// Arbitrage Opportunities Query
// =============================================================================

func (a *ArbAnalyzer) queryArbOpportunities(ctx context.Context, start, end time.Time, bucketInterval string, isDaily bool) ([]ArbOpportunity, error) {
	// Daily uses 1-second buckets over a 24× longer window, so each per-pair query
	// scans ~24× more rows than hourly. User explicit guidance: "let it run an hour
	// or more if needed". Outer timeout 10m → 90m for daily; per-pair 15s → 120s.
	outerTimeout := 10 * time.Minute
	pairTimeout := 15 * time.Second
	if isDaily {
		outerTimeout = 90 * time.Minute
		pairTimeout = 120 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, outerTimeout)
	defer cancel()
	// Step 1: Get all exchange+pair+market combinations with data
	pairs, err := a.getActivePairs(ctx, start, end)
	if err != nil {
		return nil, fmt.Errorf("get active pairs: %w", err)
	}

	// Step 2: Normalize pairs and group by exchange
	normPairMap := a.groupPairsByNormalized(pairs)

	// Step 3: Get exchange fee map
	feeMap, err := a.getExchangeFees(ctx)
	if err != nil {
		return nil, fmt.Errorf("get exchange fees: %w", err)
	}

	// Step 4: Analyze cross-exchange opportunities
	// Build a slice of all pair combinations to analyze
	type pairCombo struct {
		normPair  string
		exchAName string
		pairA     activePair
		exchBName string
		pairB     activePair
	}
	var combos []pairCombo

	for normPair, pairsByExch := range normPairMap {
		if len(pairsByExch) < 2 {
			continue
		}

		exchanges := make([]string, 0, len(pairsByExch))
		for exchName := range pairsByExch {
			exchanges = append(exchanges, exchName)
		}
		sort.Strings(exchanges)

		for i := 0; i < len(exchanges); i++ {
			for j := i + 1; j < len(exchanges); j++ {
				for _, pairA := range pairsByExch[exchanges[i]] {
					for _, pairB := range pairsByExch[exchanges[j]] {
						combos = append(combos, pairCombo{
							normPair:  normPair,
							exchAName: exchanges[i],
							pairA:     pairA,
							exchBName: exchanges[j],
							pairB:     pairB,
						})
					}
				}
			}
		}
	}

	a.logger.Info("starting concurrent spread analysis",
		zap.Int("total_pairs", len(combos)),
	)

	// Process combos through a worker pool (8 concurrent goroutines)
	const workers = 8
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var opportunities []ArbOpportunity

	var succeeded, failed, timedOut int64

comboLoop:
	for _, c := range combos {
		c := c // capture loop variable

		// Acquire semaphore slot (or bail if parent context cancelled)
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			a.logger.Warn("spread analysis cancelled, processed partial results",
				zap.Int("remaining", len(combos)),
			)
			break comboLoop
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }() // release semaphore slot

			// Per-pair timeout: 15s for hourly (most queries finish in 2-5s).
			// Daily uses 1s buckets over a 24× longer window → 120s budget per pair.
			pairCtx, pairCancel := context.WithTimeout(ctx, pairTimeout)
			defer pairCancel()

			opp, err := a.analyzeSpreadPair(pairCtx,
				c.exchAName, c.pairA.ExchID, c.pairA.Pair, c.pairA.MarketType,
				c.exchBName, c.pairB.ExchID, c.pairB.Pair, c.pairB.MarketType,
				c.normPair,
				feeMap,
				start, end,
				bucketInterval,
			)

			mu.Lock()
			defer mu.Unlock()

			if err != nil {
				if pairCtx.Err() == context.DeadlineExceeded {
					timedOut++
					a.logger.Warn("spread pair analysis timed out",
						zap.Duration("budget", pairTimeout),
						zap.String("exch_a", c.exchAName),
						zap.String("pair_a", c.pairA.Pair),
						zap.String("exch_b", c.exchBName),
						zap.String("pair_b", c.pairB.Pair),
					)
				} else {
					failed++
					a.logger.Warn("failed to analyze spread pair",
						zap.String("exch_a", c.exchAName),
						zap.String("pair_a", c.pairA.Pair),
						zap.String("exch_b", c.exchBName),
						zap.String("pair_b", c.pairB.Pair),
						zap.Error(err),
					)
				}
				return
			}

			succeeded++
			if opp != nil {
				opportunities = append(opportunities, *opp)
			}
		}()
	}

	wg.Wait()

	a.logger.Info("spread analysis complete",
		zap.Int("total_pairs", len(combos)),
		zap.Int64("succeeded", succeeded),
		zap.Int64("failed", failed),
		zap.Int64("timed_out", timedOut),
	)

	return opportunities, nil
}

// getActivePairs retrieves all exchange+pair+market combinations with data in the period
func (a *ArbAnalyzer) getActivePairs(ctx context.Context, start, end time.Time) ([]activePair, error) {
	query := `
		SELECT DISTINCT
			e.id,
			e.name,
			os.pair,
			os.market_type
		FROM orderbook_snapshots os
		JOIN exchanges e ON e.id = os.exchange_id
		WHERE os.ts_local >= $1 AND os.ts_local < $2
		  AND (os.latency_us < 10000000 OR os.latency_us = 0)
		ORDER BY e.name, os.pair, os.market_type
	`

	rows, err := a.pool.Query(ctx, query, start, end)
	if err != nil {
		return nil, fmt.Errorf("query active pairs: %w", err)
	}
	defer rows.Close()

	var pairs []activePair
	for rows.Next() {
		var p activePair
		if err := rows.Scan(&p.ExchID, &p.ExchName, &p.Pair, &p.MarketType); err != nil {
			return nil, fmt.Errorf("scan active pair: %w", err)
		}
		pairs = append(pairs, p)
	}

	return pairs, rows.Err()
}

// activePair is an internal struct for grouping
type activePair struct {
	ExchID     int
	ExchName   string
	Pair       string
	MarketType string
}

// groupPairsByNormalized maps normalized pairs to their exchange variants
func (a *ArbAnalyzer) groupPairsByNormalized(pairs []activePair) map[string]map[string][]activePair {
	result := make(map[string]map[string][]activePair)

	for _, p := range pairs {
		norm := normalizeQuoteArb(p.Pair)
		if result[norm] == nil {
			result[norm] = make(map[string][]activePair)
		}
		result[norm][p.ExchName] = append(result[norm][p.ExchName], p)
	}

	return result
}

// getExchangeFees retrieves taker fees for all exchanges
func (a *ArbAnalyzer) getExchangeFees(ctx context.Context) (map[int]float64, error) {
	query := `
		SELECT id, COALESCE(taker_fee_bps, 10) as taker_fee_bps
		FROM exchanges
	`

	rows, err := a.pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query exchange fees: %w", err)
	}
	defer rows.Close()

	feeMap := make(map[int]float64)
	for rows.Next() {
		var id int
		var fee float64
		if err := rows.Scan(&id, &fee); err != nil {
			return nil, fmt.Errorf("scan fee row: %w", err)
		}
		feeMap[id] = fee
	}

	return feeMap, rows.Err()
}

// analyzeSpreadPair analyzes spread between two exchange pairs
func (a *ArbAnalyzer) analyzeSpreadPair(
	ctx context.Context,
	exchAName string, exchAID int, pairA, marketA string,
	exchBName string, exchBID int, pairB, marketB string,
	normPair string,
	feeMap map[int]float64,
	start, end time.Time,
	bucketInterval string,
) (*ArbOpportunity, error) {
	// Never compare same exchange with itself
	if exchAID == exchBID {
		return nil, nil
	}

	// $7 = total fees (feeA + feeB) — passed as parameter so SQL FILTER
	// can use it to identify seconds where the forward leg covers fees.
	feeA := feeMap[exchAID]
	feeB := feeMap[exchBID]
	totalFees := feeA + feeB

	query := fmt.Sprintf(`
		WITH
		-- MAX(bid) and MIN(ask) capture the best-case spread within each bucket.
		-- Using AVG would dilute momentary spread spikes (Jensen's inequality:
		-- AVG(bid)-AVG(ask) <= AVG(bid-ask)), causing daily reports to miss
		-- opportunities that hourly reports find. MAX/MIN slightly overestimates
		-- (best bid and best ask may not be simultaneous) but is safe for scouting.
		snaps_a AS (
			SELECT
				time_bucket('%s', ts_local) AS bucket,
				MAX(bid_price) as bid_price,
				MIN(ask_price) as ask_price,
				AVG(bid_depth_usd) as bid_depth_usd,
				AVG(ask_depth_usd) as ask_depth_usd
			FROM orderbook_snapshots
			WHERE exchange_id = $1 AND pair = $2
			  AND ts_local >= $5 AND ts_local < $6
			  AND bid_price > 0 AND ask_price > 0
			  AND (latency_us < 10000000 OR latency_us = 0)
			GROUP BY bucket
		),
		snaps_b AS (
			SELECT
				time_bucket('%s', ts_local) AS bucket,
				MAX(bid_price) as bid_price,
				MIN(ask_price) as ask_price,
				AVG(bid_depth_usd) as bid_depth_usd,
				AVG(ask_depth_usd) as ask_depth_usd
			FROM orderbook_snapshots
			WHERE exchange_id = $3 AND pair = $4
			  AND ts_local >= $5 AND ts_local < $6
			  AND bid_price > 0 AND ask_price > 0
			  AND (latency_us < 10000000 OR latency_us = 0)
			GROUP BY bucket
		),`, bucketInterval, bucketInterval) + `
		matched AS (
			SELECT
				(a.bid_price - b.ask_price) / NULLIF(b.ask_price, 0) * 10000 AS spread_ab,
				(b.bid_price - a.ask_price) / NULLIF(a.ask_price, 0) * 10000 AS spread_ba,
				a.bid_depth_usd AS depth_a,
				b.bid_depth_usd AS depth_b
			FROM snaps_a a
			JOIN snaps_b b ON a.bucket = b.bucket
			WHERE a.bid_price > 0 AND a.ask_price > 0
			  AND b.bid_price > 0 AND b.ask_price > 0
			  -- Price sanity: reject if prices differ by >2x (different denomination/token)
			  AND a.bid_price / NULLIF(b.bid_price, 0) BETWEEN 0.5 AND 2.0
		)
		SELECT
			-- Original metrics (9 columns)
			COALESCE(AVG(spread_ab), 0),
			COALESCE(MAX(spread_ab), 0),
			COUNT(*) FILTER (WHERE spread_ab > 0),
			COALESCE(AVG(spread_ba), 0),
			COALESCE(MAX(spread_ba), 0),
			COUNT(*) FILTER (WHERE spread_ba > 0),
			COALESCE(AVG(depth_a), 0),
			COALESCE(AVG(depth_b), 0),
			COUNT(*),

			-- Round-trip metrics (8 columns)
			-- When AB leg is profitable (spread_ab > fees): what's the reverse BA?
			COALESCE(AVG(spread_ba) FILTER (WHERE spread_ab > $7), 0),
			COALESCE(MAX(spread_ba) FILTER (WHERE spread_ab > $7), 0),
			COUNT(*) FILTER (WHERE spread_ab > $7),
			-- When BA leg is profitable (spread_ba > fees): what's the reverse AB?
			COALESCE(AVG(spread_ab) FILTER (WHERE spread_ba > $7), 0),
			COALESCE(MAX(spread_ab) FILTER (WHERE spread_ba > $7), 0),
			COUNT(*) FILTER (WHERE spread_ba > $7),
			-- Round-trip gross sum in each scenario (forward + reverse spread)
			-- Note: net = gross - 2*fees (both legs pay fees)
			COALESCE(AVG(spread_ab + spread_ba) FILTER (WHERE spread_ab > $7), 0),
			COALESCE(AVG(spread_ab + spread_ba) FILTER (WHERE spread_ba > $7), 0),

			-- T-095: mean spread DURING positive-spread buckets (active-period mean).
			-- Unconditional AVG above dilutes when a pair is open for only a fraction
			-- of the window — typical of spiky pairs in 24h reports. These two
			-- values capture "what's the spread WHEN profitable", which is the true
			-- profitability signal.
			COALESCE(AVG(spread_ab) FILTER (WHERE spread_ab > 0), 0),
			COALESCE(AVG(spread_ba) FILTER (WHERE spread_ba > 0), 0)
		FROM matched
	`

	var spreadABMean, spreadABMax, spreadBAMean, spreadBAMax float64
	var avgDepthA, avgDepthB float64
	var spreadABCount, spreadBACount, totalMatched int64
	// Round-trip scan vars
	var rtAvgReverseAB, rtMaxReverseAB float64 // avg/max BA when AB leads
	var rtABCount int64
	var rtAvgReverseBA, rtMaxReverseBA float64 // avg/max AB when BA leads
	var rtBACount int64
	var rtGrossAB, rtGrossBA float64 // avg(spread_ab+spread_ba) per scenario
	// T-095 active-period means
	var spreadABMeanOpen, spreadBAMeanOpen float64

	err := a.pool.QueryRow(ctx, query,
		exchAID, pairA,
		exchBID, pairB,
		start, end,
		totalFees, // $7
	).Scan(
		&spreadABMean, &spreadABMax, &spreadABCount,
		&spreadBAMean, &spreadBAMax, &spreadBACount,
		&avgDepthA, &avgDepthB,
		&totalMatched,
		// Round-trip columns
		&rtAvgReverseAB, &rtMaxReverseAB, &rtABCount,
		&rtAvgReverseBA, &rtMaxReverseBA, &rtBACount,
		&rtGrossAB, &rtGrossBA,
		&spreadABMeanOpen, &spreadBAMeanOpen,
	)

	if err != nil && err != pgx.ErrNoRows {
		return nil, fmt.Errorf("query spread: %w", err)
	}

	if totalMatched == 0 {
		return nil, nil // No matching data
	}

	// Calculate net spreads (after fees) — feeA, feeB, totalFees already set above
	netAB := spreadABMean - totalFees
	netBA := spreadBAMean - totalFees
	// T-095: active-period nets — used by the renderer's validity filter so
	// spiky pairs (active <5% of window) don't get filtered out by dilution.
	netABOpen := spreadABMeanOpen - totalFees
	netBAOpen := spreadBAMeanOpen - totalFees

	// Round-trip net: gross sum of both legs minus 2× fees (each leg pays fees)
	// rtGrossAB = avg(spread_ab + spread_ba) when AB leads
	// Round-trip net = rtGrossAB - 2*totalFees (both forward and reverse pay full fees)
	rtNetAB := rtGrossAB - 2*totalFees
	rtNetBA := rtGrossBA - 2*totalFees

	// Sanity cap: spreads > 500 bps (5%) are almost certainly data errors
	if spreadABMean > 500 || spreadBAMean > 500 || spreadABMean < -500 || spreadBAMean < -500 {
		a.logger.Debug("rejecting anomalous spread",
			zap.String("pair_a", pairA),
			zap.String("pair_b", pairB),
			zap.Float64("spread_ab", spreadABMean),
			zap.Float64("spread_ba", spreadBAMean),
		)
		return nil, nil
	}

	// Round-trip viable: at least one direction has positive round-trip
	// AND enough data points to be statistically meaningful (>= 10 seconds)
	roundTripViable := (rtNetAB > 0 && rtABCount >= 10) || (rtNetBA > 0 && rtBACount >= 10)

	// Filter: include if net > 0 in at least one direction, OR max > 5,
	// OR round-trip viable (new — expands the set of detected opportunities)
	if netAB <= 0 && netBA <= 0 && spreadABMax <= 5 && spreadBAMax <= 5 && !roundTripViable {
		return nil, nil
	}

	minDepth := minFloat64(avgDepthA, avgDepthB)

	opp := &ArbOpportunity{
		NormPair:      normPair,
		ExchAName:     exchAName,
		ExchAMarket:   marketA,
		ExchAPair:     pairA,
		ExchAFee:      feeA,
		ExchBName:     exchBName,
		ExchBMarket:   marketB,
		ExchBPair:     pairB,
		ExchBFee:      feeB,
		SpreadABMean:     spreadABMean,
		SpreadABMax:      spreadABMax,
		SpreadABCount:    int(spreadABCount),
		NetAB:            netAB,
		SpreadBAMean:     spreadBAMean,
		SpreadBAMax:      spreadBAMax,
		SpreadBACount:    int(spreadBACount),
		NetBA:            netBA,
		SpreadABMeanOpen: spreadABMeanOpen,
		SpreadBAMeanOpen: spreadBAMeanOpen,
		NetABOpen:        netABOpen,
		NetBAOpen:        netBAOpen,
		AvgDepthAUSD:  avgDepthA,
		AvgDepthBUSD:  avgDepthB,
		MinDepthUSD:   minDepth,
		TotalMatched:  int(totalMatched),
		Bidirectional: netAB > 0 && netBA > 0,
		QuoteMismatch: isQuoteMismatch(pairA, pairB),
		HedgeType:     hedgeType(marketA, marketB),

		// Round-trip fields
		RoundTripABNet:   rtNetAB,
		RoundTripBANet:   rtNetBA,
		RoundTripABCount: int(rtABCount),
		RoundTripBACount: int(rtBACount),
		AvgReverseLegAB:  rtAvgReverseAB,
		AvgReverseLegBA:  rtAvgReverseBA,
		MaxReverseLegAB:  rtMaxReverseAB,
		MaxReverseLegBA:  rtMaxReverseBA,
		RoundTripViable:  roundTripViable,
	}

	return opp, nil
}

// =============================================================================
// Helper Functions
// =============================================================================

// normalizeQuoteArb converts pair quotes to normalized form for arb comparison.
// "BTC/USDT", "BTC/USD", "BTC/USDC" -> "BTC/$"
// "ETH/BTC" -> "ETH/BTC" (non-stablecoin quote)
// Note: normalizeQuote() exists in unified_pair_selector.go — this is arb-specific.
func normalizeQuoteArb(pair string) string {
	re := regexp.MustCompile(`/(USDT|USDC|USD)$`)
	return re.ReplaceAllString(pair, "/$")
}

// hedgeType determines the type of hedge
func hedgeType(marketA, marketB string) string {
	if marketA == "PERP" && marketB == "PERP" {
		return "PERP↔PERP"
	}
	if marketA != marketB {
		return "SPOT↔PERP"
	}
	return "SPOT↔SPOT ⚠️"
}

// isQuoteMismatch checks if two pairs have different quote assets
func isQuoteMismatch(pairA, pairB string) bool {
	parts := strings.Split(pairA, "/")
	if len(parts) != 2 {
		return false
	}
	quoteA := parts[1]

	parts = strings.Split(pairB, "/")
	if len(parts) != 2 {
		return false
	}
	quoteB := parts[1]

	return quoteA != quoteB
}

// maxFloat64 returns the maximum of two float64 values
func maxFloat64(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

// minFloat64 returns the minimum of two float64 values
func minFloat64(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

// countUniquePairs returns the number of unique normalized pairs analyzed
func countUniquePairs(opps []ArbOpportunity) int {
	pairSet := make(map[string]bool)
	for _, opp := range opps {
		pairSet[opp.NormPair] = true
	}
	return len(pairSet)
}

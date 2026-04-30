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
// Daily arbitrage analyzer — extracted from parsers/go-parser/arb_analyzer.go.
//
// Standalone one-shot runner that performs the full 24h cross-exchange spread
// aggregation against orderbook_snapshots. Designed to run in "quarantine
// mode" — the parser is stopped during the daily query so the heavy 1-second
// bucket aggregation has full DB resources (see scripts/run_daily_quarantine.sh).
//
// The SQL is byte-for-byte identical to the parser's daily-mode SQL; only the
// per-pair (120s -> 600s) and outer (90m -> 6h) timeouts are bumped because
// the quiet-DB scenario should be much faster but we want generous insurance.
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
	NormPair    string  // "BTC/$"
	ExchAName   string
	ExchAMarket string // "SPOT" or "PERP"
	ExchAPair   string // original pair "BTC/USDT"
	ExchAFee    float64
	ExchBName   string
	ExchBMarket string
	ExchBPair   string // original pair "BTC/USD"
	ExchBFee    float64

	SpreadABMean  float64
	SpreadABMax   float64
	SpreadABCount int
	NetAB         float64

	SpreadBAMean  float64
	SpreadBAMax   float64
	SpreadBACount int
	NetBA         float64

	// T-095: AVG(spread) computed ONLY over buckets where spread is positive.
	// This is the "mean width during active periods" — the true profitability
	// signal. The unconditional Mean above dilutes when the pair is open for
	// only a fraction of the window (typical of spiky pairs in 24h reports).
	// NetABOpen / NetBAOpen are the corresponding "net when open" — used by
	// the HTML renderer's validity filter so spiky pairs don't get filtered
	// out by the dilution effect.
	SpreadABMeanOpen float64
	SpreadBAMeanOpen float64
	NetABOpen        float64
	NetBAOpen        float64

	AvgDepthAUSD float64
	AvgDepthBUSD float64
	MinDepthUSD  float64

	TotalMatched  int
	Bidirectional bool
	QuoteMismatch bool
	HedgeType     string

	RoundTripABNet   float64
	RoundTripBANet   float64
	RoundTripABCount int
	RoundTripBACount int
	AvgReverseLegAB  float64
	AvgReverseLegBA  float64
	MaxReverseLegAB  float64
	MaxReverseLegBA  float64
	RoundTripViable  bool
}

// HourlyReport is the complete daily arbitrage analysis report. The struct
// name is preserved from the parser so the HTML renderer copy can be used
// verbatim.
type HourlyReport struct {
	Location           string
	PeriodStart        time.Time
	PeriodEnd          time.Time
	Quality            []DataQualityRow
	Opportunities      []ArbOpportunity
	TotalPairsAnalyzed int
	ServerLocation     string
	ReportType         string // always "Daily" for this runner
}

// activePair groups exchange+pair+market rows.
type activePair struct {
	ExchID     int
	ExchName   string
	Pair       string
	MarketType string
}

// DailyAnalyzer runs the daily aggregation against an open pgx pool.
type DailyAnalyzer struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

// NewDailyAnalyzer creates the analyzer. It does not open any DB connections.
func NewDailyAnalyzer(pool *pgxpool.Pool, logger *zap.Logger) *DailyAnalyzer {
	return &DailyAnalyzer{pool: pool, logger: logger}
}

// RunDailyReport runs the daily aggregation for the last full UTC day
// (00:00 -> 00:00). Returns a populated HourlyReport with ReportType="Daily".
func (a *DailyAnalyzer) RunDailyReport(ctx context.Context) (*HourlyReport, error) {
	now := time.Now().UTC()
	periodEnd := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	periodStart := periodEnd.Add(-24 * time.Hour)
	return a.runReport(ctx, periodStart, periodEnd)
}

func (a *DailyAnalyzer) runReport(ctx context.Context, periodStart, periodEnd time.Time) (*HourlyReport, error) {
	a.logger.Info("running daily arbitrage report",
		zap.Time("period_start", periodStart),
		zap.Time("period_end", periodEnd),
	)

	// Always 1-second buckets for the daily report (see arb_analyzer.go T-083 note).
	bucketInterval := "1 second"

	// Quality query: scan only the last hour (cheap, proven fast).
	qualStart := periodEnd.Add(-1 * time.Hour)
	qualPeriodSec := 3600
	quality, err := a.queryDataQuality(ctx, qualStart, periodEnd, qualPeriodSec)
	if err != nil {
		return nil, fmt.Errorf("query data quality: %w", err)
	}

	opps, err := a.queryArbOpportunities(ctx, periodStart, periodEnd, bucketInterval)
	if err != nil {
		a.logger.Warn("failed to query arb opportunities, report will have 0 opps",
			zap.Error(err),
			zap.String("bucket_interval", bucketInterval),
		)
		opps = nil
	}

	sort.Slice(opps, func(i, j int) bool {
		netI := maxFloat64(opps[i].NetAB, opps[i].NetBA)
		netJ := maxFloat64(opps[j].NetAB, opps[j].NetBA)
		return netI > netJ
	})

	return &HourlyReport{
		Location:           "UTC",
		PeriodStart:        periodStart,
		PeriodEnd:          periodEnd,
		Quality:            quality,
		Opportunities:      opps,
		TotalPairsAnalyzed: countUniquePairs(opps),
		ServerLocation:     "UTC",
		ReportType:         "Daily",
	}, nil
}

// =============================================================================
// Data Quality Query (copied verbatim from parsers/go-parser/arb_analyzer.go)
// =============================================================================

func (a *DailyAnalyzer) queryDataQuality(ctx context.Context, start, end time.Time, periodSeconds int) ([]DataQualityRow, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 180*time.Second)
	defer cancel()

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
		a.logger.Warn("failed to query stale pairs", zap.Error(err))
		return results, nil
	}
	defer staleRows.Close()

	staleMap := make(map[string]int)
	for staleRows.Next() {
		var exchName, marketType string
		var cnt int
		if err := staleRows.Scan(&exchName, &marketType, &cnt); err != nil {
			a.logger.Warn("failed to scan stale row", zap.Error(err))
			continue
		}
		staleMap[exchName+"|"+marketType] = cnt
	}

	for i := range results {
		key := results[i].ExchangeName + "|" + results[i].MarketType
		results[i].StalePairs = staleMap[key]
	}

	return results, nil
}

// =============================================================================
// Arbitrage Opportunities Query
//
// Per-pair and outer timeouts are bumped vs the parser-embedded version
// (T-088b): per-pair 120s -> 600s, outer 90m -> 6h. On a quiet DB the actual
// per-pair runtime is expected to be 5-30s; the bumped budget is insurance.
// =============================================================================

func (a *DailyAnalyzer) queryArbOpportunities(ctx context.Context, start, end time.Time, bucketInterval string) ([]ArbOpportunity, error) {
	const outerTimeout = 6 * time.Hour
	const pairTimeout = 600 * time.Second

	ctx, cancel := context.WithTimeout(ctx, outerTimeout)
	defer cancel()

	pairs, err := a.getActivePairs(ctx, start, end)
	if err != nil {
		return nil, fmt.Errorf("get active pairs: %w", err)
	}

	normPairMap := a.groupPairsByNormalized(pairs)

	feeMap, err := a.getExchangeFees(ctx)
	if err != nil {
		return nil, fmt.Errorf("get exchange fees: %w", err)
	}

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

	const workers = 8
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var opportunities []ArbOpportunity

	var succeeded, failed, timedOut int64

comboLoop:
	for _, c := range combos {
		c := c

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
			defer func() { <-sem }()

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

func (a *DailyAnalyzer) getActivePairs(ctx context.Context, start, end time.Time) ([]activePair, error) {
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

// groupPairsByNormalized maps normalized pair -> exchange -> []activePair.
// Exposed (lowercase) for testing of pair-enumeration logic.
func (a *DailyAnalyzer) groupPairsByNormalized(pairs []activePair) map[string]map[string][]activePair {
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

func (a *DailyAnalyzer) getExchangeFees(ctx context.Context) (map[int]float64, error) {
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

// analyzeSpreadPair — SQL byte-for-byte identical to the parser's daily code path.
func (a *DailyAnalyzer) analyzeSpreadPair(
	ctx context.Context,
	exchAName string, exchAID int, pairA, marketA string,
	exchBName string, exchBID int, pairB, marketB string,
	normPair string,
	feeMap map[int]float64,
	start, end time.Time,
	bucketInterval string,
) (*ArbOpportunity, error) {
	if exchAID == exchBID {
		return nil, nil
	}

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
			-- The unconditional AVG above dilutes when a pair is only open for a
			-- fraction of the window — typical of spiky pairs in 24h reports.
			-- These two values capture "what's the spread width WHEN the pair is
			-- profitable", which is the true profitability signal for the trader.
			COALESCE(AVG(spread_ab) FILTER (WHERE spread_ab > 0), 0),
			COALESCE(AVG(spread_ba) FILTER (WHERE spread_ba > 0), 0)
		FROM matched
	`

	var spreadABMean, spreadABMax, spreadBAMean, spreadBAMax float64
	var avgDepthA, avgDepthB float64
	var spreadABCount, spreadBACount, totalMatched int64
	var rtAvgReverseAB, rtMaxReverseAB float64
	var rtABCount int64
	var rtAvgReverseBA, rtMaxReverseBA float64
	var rtBACount int64
	var rtGrossAB, rtGrossBA float64
	// T-095: active-period means (mean spread when > 0)
	var spreadABMeanOpen, spreadBAMeanOpen float64

	err := a.pool.QueryRow(ctx, query,
		exchAID, pairA,
		exchBID, pairB,
		start, end,
		totalFees,
	).Scan(
		&spreadABMean, &spreadABMax, &spreadABCount,
		&spreadBAMean, &spreadBAMax, &spreadBACount,
		&avgDepthA, &avgDepthB,
		&totalMatched,
		&rtAvgReverseAB, &rtMaxReverseAB, &rtABCount,
		&rtAvgReverseBA, &rtMaxReverseBA, &rtBACount,
		&rtGrossAB, &rtGrossBA,
		&spreadABMeanOpen, &spreadBAMeanOpen,
	)

	if err != nil && err != pgx.ErrNoRows {
		return nil, fmt.Errorf("query spread: %w", err)
	}

	if totalMatched == 0 {
		return nil, nil
	}

	netAB := spreadABMean - totalFees
	netBA := spreadBAMean - totalFees
	// T-095: net spread WHEN active. For sparse pairs (open <5% of window) the
	// unconditional mean is diluted to ~0 and the trader looks at netAB
	// thinking the pair is unprofitable, even though the active-period spread
	// is wide and the pair IS profitable when traded during those windows.
	// netABOpen / netBAOpen surface that signal to the validity filter.
	netABOpen := spreadABMeanOpen - totalFees
	netBAOpen := spreadBAMeanOpen - totalFees

	rtNetAB := rtGrossAB - 2*totalFees
	rtNetBA := rtGrossBA - 2*totalFees

	if spreadABMean > 500 || spreadBAMean > 500 || spreadABMean < -500 || spreadBAMean < -500 {
		a.logger.Debug("rejecting anomalous spread",
			zap.String("pair_a", pairA),
			zap.String("pair_b", pairB),
			zap.Float64("spread_ab", spreadABMean),
			zap.Float64("spread_ba", spreadBAMean),
		)
		return nil, nil
	}

	roundTripViable := (rtNetAB > 0 && rtABCount >= 10) || (rtNetBA > 0 && rtBACount >= 10)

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
// Helpers (verbatim from parsers/go-parser/arb_analyzer.go)
// =============================================================================

func normalizeQuoteArb(pair string) string {
	re := regexp.MustCompile(`/(USDT|USDC|USD)$`)
	return re.ReplaceAllString(pair, "/$")
}

func hedgeType(marketA, marketB string) string {
	if marketA == "PERP" && marketB == "PERP" {
		return "PERP↔PERP"
	}
	if marketA != marketB {
		return "SPOT↔PERP"
	}
	return "SPOT↔SPOT ⚠️"
}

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

func maxFloat64(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func minFloat64(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

func countUniquePairs(opps []ArbOpportunity) int {
	pairSet := make(map[string]bool)
	for _, opp := range opps {
		pairSet[opp.NormPair] = true
	}
	return len(pairSet)
}

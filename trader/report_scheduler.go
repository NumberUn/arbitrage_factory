package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"go.uber.org/zap"
)

// ReportScheduler generates and sends periodic HTML reports
type ReportScheduler struct {
	store     *TradeStore
	exchanges map[string]Exchange
	strategy  *Strategy
	balancer  *Balancer
	telegram  *TelegramReporter
	botToken  string
	chatID    string
	log       *zap.Logger
}

func NewReportScheduler(
	store *TradeStore,
	exchanges map[string]Exchange,
	strategy *Strategy,
	balancer *Balancer,
	telegram *TelegramReporter,
	botToken, chatID string,
	log *zap.Logger,
) *ReportScheduler {
	return &ReportScheduler{
		store: store, exchanges: exchanges, strategy: strategy,
		balancer: balancer, telegram: telegram,
		botToken: botToken, chatID: chatID, log: log,
	}
}

// Start runs hourly and daily report timers.
func (rs *ReportScheduler) Start(ctx context.Context) {
	go rs.runLoop(ctx)
}

func (rs *ReportScheduler) runLoop(ctx context.Context) {
	// Send both reports immediately on startup so the user sees them right away
	now := time.Now().UTC()
	rs.generateAndSend(ctx, "Hourly", now.Add(-1*time.Hour), now)
	rs.generateAndSend(ctx, "Daily", now.Add(-24*time.Hour), now)

	// Then fire every minute; send report at :05 past each hour (daily at 00:05 UTC).
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case t := <-ticker.C:
			if t.Minute() == 5 {
				if t.Hour() == 0 {
					// Daily report: covers last 24h
					rs.generateAndSend(ctx, "Daily", t.Add(-24*time.Hour), t)
				}
				// Hourly report: covers last hour
				rs.generateAndSend(ctx, "Hourly", t.Add(-1*time.Hour), t)
			}
		}
	}
}

func (rs *ReportScheduler) generateAndSend(ctx context.Context, reportType string, start, end time.Time) {
	rs.log.Info("generating report", zap.String("type", reportType))

	// 1. Get trade stats
	stats, err := rs.store.GetTradeStats(start)
	if err != nil {
		rs.log.Error("report: get trade stats", zap.Error(err))
		return
	}

	// 2. Get individual trades for hourly PnL breakdown
	trades, err := rs.store.GetTradesSince(start)
	if err != nil {
		rs.log.Error("report: get trades", zap.Error(err))
		return
	}

	// 3. Build hourly PnL buckets
	hourlyPnL := buildHourlyPnL(trades, start)

	// 4. Build exchange pair stats
	exchStats := buildExchPairStats(trades)

	// 5. Get positions from each exchange
	positions := rs.collectPositions(ctx)

	// 6. Get circuit breaker status from strategy
	cbStatus := rs.getCircuitBreakerStatus()

	// 7. Build report
	report := &DailyReport{
		ReportType:        reportType,
		Server:            hostname(),
		PeriodStart:       start,
		PeriodEnd:         end,
		TotalTrades:       stats.TotalTrades,
		HedgedTrades:      stats.HedgedTrades,
		SingleLegTrades:   stats.SingleLegTrades,
		WinRate:           stats.WinRate,
		AvgProfitBps:      stats.AvgProfitBps,
		TotalPnLUSD:       stats.TotalPnLUSD,
		HourlyPnL:         hourlyPnL,
		ExchangePairStats: exchStats,
		Positions:         positions,
		BalancerActive:    true,
		BalancerInterval:  90 * time.Second,
		CircuitBreakers:   cbStatus,
	}

	// 8. Generate HTML
	html := GenerateHTMLReport(report)

	// 9. Send to Telegram
	filename := fmt.Sprintf("arb_report_%s_%s.html",
		strings.ToLower(reportType),
		end.Format("2006-01-02_15-04"),
	)

	if err := SendTelegramDocument(rs.botToken, rs.chatID, filename, []byte(html)); err != nil {
		rs.log.Error("report: send telegram", zap.Error(err))
		return
	}

	rs.log.Info("report sent", zap.String("type", reportType), zap.String("file", filename))
}

// buildHourlyPnL buckets trades by hour and computes cumulative PnL.
func buildHourlyPnL(trades []TradeRecord, start time.Time) []HourlyPnLBucket {
	// Accumulate PnL per hour-of-day slot relative to start
	hourPnL := make(map[int]float64)
	for _, t := range trades {
		// Hours elapsed since start, floored
		h := int(t.Timestamp.Sub(start).Hours())
		if h < 0 {
			h = 0
		}
		hourPnL[h] += t.RealizedUSD
	}

	if len(hourPnL) == 0 {
		return nil
	}

	// Find max hour index
	maxH := 0
	for h := range hourPnL {
		if h > maxH {
			maxH = h
		}
	}

	buckets := make([]HourlyPnLBucket, 0, maxH+1)
	cum := 0.0
	for h := 0; h <= maxH; h++ {
		cum += hourPnL[h]
		buckets = append(buckets, HourlyPnLBucket{
			Hour:      start.Add(time.Duration(h) * time.Hour).Hour(),
			CumPnLUSD: cum,
		})
	}
	return buckets
}

// buildExchPairStats groups trades by buy_exch+sell_exch and counts hedged/single-leg.
func buildExchPairStats(trades []TradeRecord) []ExchPairStat {
	type key struct{ buy, sell string }
	type agg struct {
		hedged    int
		singleLeg int
		totalBps  float64
		hedgedN   int
	}

	m := make(map[key]*agg)
	for _, t := range trades {
		k := key{t.BuyExch, t.SellExch}
		if m[k] == nil {
			m[k] = &agg{}
		}
		a := m[k]
		if t.BuyStatus == "filled" && t.SellStatus == "filled" {
			a.hedged++
			a.totalBps += t.RealizedBps
			a.hedgedN++
		} else if t.BuyStatus == "failed" || t.SellStatus == "failed" {
			a.singleLeg++
		}
	}

	stats := make([]ExchPairStat, 0, len(m))
	for k, a := range m {
		avg := 0.0
		if a.hedgedN > 0 {
			avg = a.totalBps / float64(a.hedgedN)
		}
		stats = append(stats, ExchPairStat{
			BuyExch:   k.buy,
			SellExch:  k.sell,
			Hedged:    a.hedged,
			SingleLeg: a.singleLeg,
			AvgPnLBps: avg,
		})
	}
	return stats
}

// collectPositions calls GetPositions on each exchange and builds PositionSnapshot list.
func (rs *ReportScheduler) collectPositions(ctx context.Context) []PositionSnapshot {
	// Aggregate positions per pair across exchanges
	type pairData struct {
		positions   map[string]float64 // exchange → signed size
		unrealPnL   float64
	}
	pairMap := make(map[string]*pairData)

	for exchName, exch := range rs.exchanges {
		positions, err := exch.GetPositions(ctx)
		if err != nil {
			rs.log.Warn("report: get positions failed",
				zap.String("exchange", exchName),
				zap.Error(err),
			)
			continue
		}
		for _, pos := range positions {
			if pairMap[pos.Symbol] == nil {
				pairMap[pos.Symbol] = &pairData{positions: make(map[string]float64)}
			}
			pd := pairMap[pos.Symbol]
			signed := pos.Size
			if pos.Side == SideSell {
				signed = -signed
			}
			pd.positions[exchName] = signed
			pd.unrealPnL += pos.UnrealizedPnL
		}
	}

	snapshots := make([]PositionSnapshot, 0, len(pairMap))
	for pair, pd := range pairMap {
		net := 0.0
		for _, v := range pd.positions {
			net += v
		}
		// Hedged: net exposure close to zero (within 5% of max leg size)
		maxLeg := 0.0
		for _, v := range pd.positions {
			if v < 0 {
				v = -v
			}
			if v > maxLeg {
				maxLeg = v
			}
		}
		isHedged := maxLeg == 0 || (net < 0 && -net/maxLeg < 0.05) || (net >= 0 && net/maxLeg < 0.05)

		snapshots = append(snapshots, PositionSnapshot{
			Pair:        pair,
			Positions:   pd.positions,
			NetExposure: net,
			UnrealPnL:   pd.unrealPnL,
			IsHedged:    isHedged,
		})
	}
	return snapshots
}

// getCircuitBreakerStatus reads from strategy's exchDisabledUntil map.
func (rs *ReportScheduler) getCircuitBreakerStatus() []CircuitBreakerStatus {
	cbMap := rs.strategy.GetCircuitBreakerStatus()
	now := time.Now()
	statuses := make([]CircuitBreakerStatus, 0, len(cbMap))
	for exch, until := range cbMap {
		statuses = append(statuses, CircuitBreakerStatus{
			Exchange:  exch,
			IsTripped: now.Before(until),
			Until:     until,
		})
	}
	return statuses
}

// hostname returns the machine hostname, or "Unknown" on error.
func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "Unknown"
	}
	return h
}

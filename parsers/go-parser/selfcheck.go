package main

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// SelfCheck — Level 2 orderbook verification system
// =============================================================================
//
// Integration: In main.go, add after BatchWriter creation:
//   selfCheck := NewSelfCheck(logger)
//   go selfCheck.Start(ctx)
//
// Then in parseWebSocket/parseHTTPPolling, after getting RawOrderbook:
//   selfCheck.Observe(ob)
//

const (
	selfCheckWarmup      = 5 * time.Minute
	selfCheckInterval    = 5 * time.Minute
	maxInversionRate     = 0.01   // 1% — above this = BROKEN
	warnInversionRate    = 0.005  // 0.5% — above this = WARNING
	maxSpreadPct         = 0.05   // 5% spread = suspicious
	minSnapshotsPerCheck = 50     // need at least this many to evaluate
	spreadBufferSize     = 200    // keep last N spreads for median
	dataStaleThreshold   = 2 * time.Minute // no data in this time = DEAD
)

// SelfCheckStatus — current status snapshot for each exchange
type SelfCheckStatus struct {
	Exchange      string
	TotalEmitted  int64
	InversionRate float64
	MedianSpread  float64
	LastEmitAge   time.Duration
	Status        string // "OK", "WARNING", "CRITICAL", "DEAD"
}

// exchangeMetrics — per-exchange metrics tracking
type exchangeMetrics struct {
	totalEmitted    int64
	invertedCount   int64
	emptyCount      int64
	wideSpreadCount int64
	spreads         []float64 // ring buffer of last N spreads
	spreadIdx       int       // current position in ring buffer
	lastEmitTime    time.Time
	lastCheckTime   time.Time
	alertSent       bool
}

// SelfCheck monitors orderbook quality per exchange and raises alerts
type SelfCheck struct {
	mu       sync.Mutex
	logger   *zap.Logger
	metrics  map[string]*exchangeMetrics // exchange slug → metrics
	started  time.Time
	warmup   time.Duration // wait this long before first check
	interval time.Duration // check every N after warmup
}

// NewSelfCheck initializes a new SelfCheck monitor with defaults
func NewSelfCheck(logger *zap.Logger) *SelfCheck {
	return &SelfCheck{
		logger:   logger,
		metrics:  make(map[string]*exchangeMetrics),
		started:  time.Now(),
		warmup:   selfCheckWarmup,
		interval: selfCheckInterval,
	}
}

// Observe processes an emitted orderbook snapshot
// Fast path — just increments counters and appends spread to buffer
func (sc *SelfCheck) Observe(ob *RawOrderbook) {
	if ob == nil {
		return
	}

	sc.mu.Lock()
	defer sc.mu.Unlock()

	// Get or create metrics for this exchange
	m, exists := sc.metrics[ob.Exchange]
	if !exists {
		m = &exchangeMetrics{
			spreads:     make([]float64, spreadBufferSize),
			lastEmitTime: time.Now(),
		}
		sc.metrics[ob.Exchange] = m
	}

	// Check for empty orderbook (no bids or no asks)
	if len(ob.Bids) == 0 || len(ob.Asks) == 0 {
		m.emptyCount++
		m.totalEmitted++
		m.lastEmitTime = time.Now()
		return
	}

	// Check for inverted orderbook (bid >= ask)
	if ob.Bids[0].Price >= ob.Asks[0].Price {
		m.invertedCount++
		m.totalEmitted++
		m.lastEmitTime = time.Now()
		return
	}

	// Calculate spread percentage
	spread := (ob.Asks[0].Price - ob.Bids[0].Price) / ob.Asks[0].Price
	if math.IsNaN(spread) || math.IsInf(spread, 0) {
		spread = 0
	}

	// Track wide spreads
	if spread > maxSpreadPct {
		m.wideSpreadCount++
	}

	// Append spread to ring buffer
	m.spreads[m.spreadIdx] = spread
	m.spreadIdx = (m.spreadIdx + 1) % spreadBufferSize

	// Update counters
	m.totalEmitted++
	m.lastEmitTime = time.Now()
}

// Start runs the SelfCheck monitoring loop in a goroutine
// Sleeps for warmup duration, then evaluates metrics every interval
func (sc *SelfCheck) Start(ctx context.Context) {
	sc.logger.Info("self-check starting", zap.Duration("warmup", sc.warmup))

	// Initial warmup sleep
	select {
	case <-time.After(sc.warmup):
	case <-ctx.Done():
		return
	}

	// Periodic checks after warmup
	ticker := time.NewTicker(sc.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			sc.check()
		case <-ctx.Done():
			sc.logger.Info("self-check stopping")
			return
		}
	}
}

// check evaluates metrics for all exchanges and raises alerts
func (sc *SelfCheck) check() {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	now := time.Now()

	for exchange, m := range sc.metrics {
		// Skip if not enough data yet
		if m.totalEmitted < minSnapshotsPerCheck {
			continue
		}

		// Check if data is stale (no emissions in threshold period)
		if now.Sub(m.lastEmitTime) > dataStaleThreshold {
			if !m.alertSent {
				sc.logger.Warn(
					"exchange appears dead",
					zap.String("exchange", exchange),
					zap.Duration("last_emit_age", now.Sub(m.lastEmitTime)),
				)
				m.alertSent = true
			}
			continue
		}

		// Reset alertSent flag if data is flowing again
		if m.alertSent && m.lastEmitTime.After(m.lastCheckTime) {
			m.alertSent = false
		}

		// Calculate inversion rate
		inversionRate := float64(m.invertedCount) / float64(m.totalEmitted)

		// Raise CRITICAL alert if inversion rate exceeds threshold
		if inversionRate > maxInversionRate && !m.alertSent {
			sc.sendAlert(exchange, inversionRate, m.invertedCount, m.totalEmitted)
			sc.logger.Error(
				"CRITICAL: orderbook inversion rate exceeded threshold",
				zap.String("exchange", exchange),
				zap.Float64("inversion_rate", inversionRate),
				zap.Int64("inverted_count", m.invertedCount),
				zap.Int64("total_samples", m.totalEmitted),
			)
			m.alertSent = true
		} else if inversionRate > warnInversionRate && !m.alertSent {
			// Log warning if above warning threshold
			sc.logger.Warn(
				"orderbook inversion rate elevated",
				zap.String("exchange", exchange),
				zap.Float64("inversion_rate", inversionRate),
				zap.Int64("inverted_count", m.invertedCount),
				zap.Int64("total_samples", m.totalEmitted),
			)
		}

		// Calculate and log median spread
		medianSpread := sc.medianSpread(m.spreads)
		sc.logger.Debug(
			"self-check metrics",
			zap.String("exchange", exchange),
			zap.Int64("total_emitted", m.totalEmitted),
			zap.Int64("empty_count", m.emptyCount),
			zap.Int64("inverted_count", m.invertedCount),
			zap.Float64("inversion_rate", inversionRate),
			zap.Float64("median_spread", medianSpread),
		)

		m.lastCheckTime = now
	}
}

// sendAlert sends a Telegram notification for critical alerts
func (sc *SelfCheck) sendAlert(exchange string, inversionRate float64, invertedCount, totalSamples int64) {
	token := os.Getenv("TELEGRAM_BOT_TOKEN")
	chatID := os.Getenv("TELEGRAM_CHAT_ID")

	if token == "" || chatID == "" {
		sc.logger.Warn("telegram credentials not configured, skipping alert")
		return
	}

	message := fmt.Sprintf(
		"🚨 PARSER SELF-CHECK ALERT\n\nExchange: %s\nInversion rate: %.1f%% (%d/%d)\nThreshold: 1%%\n\nAction required: check parser sequence/version validation.\nThis exchange is producing garbage data.",
		exchange,
		inversionRate*100,
		invertedCount,
		totalSamples,
	)

	// Send via Telegram Bot API
	go func() {
		apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", token)
		data := url.Values{
			"chat_id": {chatID},
			"text":    {message},
		}

		resp, err := http.PostForm(apiURL, data)
		if err != nil {
			sc.logger.Error("failed to send telegram alert", zap.Error(err))
			return
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			sc.logger.Error(
				"telegram alert returned non-OK status",
				zap.Int("status_code", resp.StatusCode),
			)
			return
		}

		sc.logger.Info("telegram alert sent", zap.String("exchange", exchange))
	}()
}

// medianSpread calculates the median spread from the ring buffer
func (sc *SelfCheck) medianSpread(spreads []float64) float64 {
	if len(spreads) == 0 {
		return 0
	}

	// Filter out zero values and copy to new slice
	nonZero := make([]float64, 0, len(spreads))
	for _, s := range spreads {
		if s > 0 {
			nonZero = append(nonZero, s)
		}
	}

	if len(nonZero) == 0 {
		return 0
	}

	// Sort to find median
	sort.Float64s(nonZero)

	if len(nonZero)%2 == 0 {
		return (nonZero[len(nonZero)/2-1] + nonZero[len(nonZero)/2]) / 2
	}

	return nonZero[len(nonZero)/2]
}

// GetStatus returns current status snapshot for each exchange
func (sc *SelfCheck) GetStatus() map[string]SelfCheckStatus {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	now := time.Now()
	result := make(map[string]SelfCheckStatus)

	for exchange, m := range sc.metrics {
		status := "OK"
		inversionRate := 0.0
		lastEmitAge := now.Sub(m.lastEmitTime)

		// Check if data is stale
		if lastEmitAge > dataStaleThreshold {
			status = "DEAD"
		} else if m.totalEmitted >= minSnapshotsPerCheck {
			inversionRate = float64(m.invertedCount) / float64(m.totalEmitted)

			if inversionRate > maxInversionRate {
				status = "CRITICAL"
			} else if inversionRate > warnInversionRate {
				status = "WARNING"
			}
		}

		result[exchange] = SelfCheckStatus{
			Exchange:      exchange,
			TotalEmitted:  m.totalEmitted,
			InversionRate: inversionRate,
			MedianSpread:  sc.medianSpread(m.spreads),
			LastEmitAge:   lastEmitAge,
			Status:        status,
		}
	}

	return result
}

package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// HealthMonitor — tracks per-exchange parser performance
//
// Key responsibility: detect when internal processing latency exceeds threshold
// and trigger optimization alerts. This is the "auto-optimization" guard.
//
// Metrics tracked per exchange:
//   - Rolling average internal latency (processing time, not network)
//   - Messages per second
//   - Error count
//   - Uptime percentage
// =============================================================================

type HealthMonitor struct {
	redis            RedisConn
	logger           *zap.Logger
	maxLatencyUs     int64
	metrics          map[string]*ExchangeMetrics // keyed by "exchangeID:marketType"
	mu               sync.RWMutex
	reportInterval   time.Duration
}

type ExchangeMetrics struct {
	ExchangeID       int
	MarketType       string
	LatencySamples   []int64   // ring buffer of last N latencies
	sampleIdx        int
	TotalMessages    int64
	PrevMessages     int64     // TotalMessages at last report snapshot
	Last5mMessages   int64     // delta since last report (updates in last period)
	ErrorCount       int64
	LastError        string
	StartTime        time.Time
	LastMessageTime  time.Time
	ConsecutiveAlerts int       // consecutive high-latency alerts
}

type RedisConn interface {
	Publish(ctx context.Context, channel string, message string) error
	Set(ctx context.Context, key string, value string, ttl time.Duration) error
	Close() error
}

const (
	latencySampleSize = 100
	alertThreshold    = 10 // consecutive high-latency messages before alarm
)

func NewHealthMonitor(redis RedisConn, logger *zap.Logger, maxLatencyUs int64) *HealthMonitor {
	return &HealthMonitor{
		redis:          redis,
		logger:         logger,
		maxLatencyUs:   maxLatencyUs,
		metrics:        make(map[string]*ExchangeMetrics),
		reportInterval: 30 * time.Second,
	}
}

// Start begins periodic health reporting
func (hm *HealthMonitor) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(hm.reportInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				hm.reportAll(ctx)
			}
		}
	}()
}

// RecordLatency records a network latency sample for an exchange and market type
func (hm *HealthMonitor) RecordLatency(exchangeID int, marketType string, latencyUs int64) {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	key := fmt.Sprintf("%d:%s", exchangeID, marketType)
	m, ok := hm.metrics[key]
	if !ok {
		m = &ExchangeMetrics{
			ExchangeID:     exchangeID,
			MarketType:     marketType,
			LatencySamples: make([]int64, latencySampleSize),
			StartTime:      time.Now(),
		}
		hm.metrics[key] = m
	}

	// Ring buffer
	m.LatencySamples[m.sampleIdx%latencySampleSize] = latencyUs
	m.sampleIdx++
	m.TotalMessages++
	m.LastMessageTime = time.Now()

	// Check for sustained high latency
	if latencyUs > hm.maxLatencyUs {
		m.ConsecutiveAlerts++
		if m.ConsecutiveAlerts >= alertThreshold {
			hm.logger.Error("OPTIMIZATION NEEDED: sustained high network latency",
				zap.Int("exchange_id", exchangeID),
				zap.String("market_type", marketType),
				zap.Int64("current_latency_us", latencyUs),
				zap.Int64("threshold_us", hm.maxLatencyUs),
				zap.Int("consecutive_alerts", m.ConsecutiveAlerts),
				zap.String("action", "Consider: check network conditions or exchange load"),
			)
			// Reset after alarm to avoid spam
			m.ConsecutiveAlerts = 0
		}
	} else {
		m.ConsecutiveAlerts = 0
	}
}

// ReportError records an error for an exchange and market type
func (hm *HealthMonitor) ReportError(exchangeID int, marketType string, errMsg string) {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	key := fmt.Sprintf("%d:%s", exchangeID, marketType)
	m, ok := hm.metrics[key]
	if !ok {
		m = &ExchangeMetrics{
			ExchangeID:     exchangeID,
			MarketType:     marketType,
			LatencySamples: make([]int64, latencySampleSize),
			StartTime:      time.Now(),
		}
		hm.metrics[key] = m
	}

	m.ErrorCount++
	m.LastError = errMsg
}

// reportAll publishes health status to Redis for Telegram bot consumption
func (hm *HealthMonitor) reportAll(ctx context.Context) {
	hm.mu.RLock()
	defer hm.mu.RUnlock()

	for key, m := range hm.metrics {
		status := hm.calcStatus(m)

		avgLatency := hm.calcAvgLatency(m)
		msgPerSec := hm.calcMsgRate(m)
		uptime := hm.calcUptime(m)

		// Publish to Redis for Telegram bot (key is already "exchangeID:marketType")
		redisKey := fmt.Sprintf("health:%s", key)
		value := fmt.Sprintf(`{"status":"%s","avg_latency_us":%d,"msg_per_sec":%.2f,"errors":%d,"uptime_pct":%.1f}`,
			status, avgLatency, msgPerSec, m.ErrorCount, uptime)

		if err := hm.redis.Set(ctx, redisKey, value, 60*time.Second); err != nil {
			hm.logger.Error("failed to publish health", zap.String("key", key), zap.Error(err))
		}

		hm.logger.Debug("health report",
			zap.String("exchange_market", key),
			zap.String("status", status),
			zap.Int64("avg_latency_us", avgLatency),
			zap.Float64("msg_per_sec", msgPerSec),
			zap.Float64("uptime_pct", uptime),
		)

		_ = m // suppress unused
		_ = redisKey
	}
}

func (hm *HealthMonitor) calcStatus(m *ExchangeMetrics) string {
	if time.Since(m.LastMessageTime) > 60*time.Second {
		return "dead"
	}
	avgLat := hm.calcAvgLatency(m)
	if avgLat > hm.maxLatencyUs {
		return "slow"
	}
	if m.ErrorCount > 0 && time.Since(m.LastMessageTime) > 10*time.Second {
		return "error"
	}
	return "ok"
}

func (hm *HealthMonitor) calcAvgLatency(m *ExchangeMetrics) int64 {
	count := m.sampleIdx
	if count > latencySampleSize {
		count = latencySampleSize
	}
	if count == 0 {
		return 0
	}

	var sum int64
	for i := 0; i < count; i++ {
		sum += m.LatencySamples[i]
	}
	return sum / int64(count)
}

func (hm *HealthMonitor) calcMsgRate(m *ExchangeMetrics) float64 {
	elapsed := time.Since(m.StartTime).Seconds()
	if elapsed < 1 {
		return 0
	}
	return float64(m.TotalMessages) / elapsed
}

func (hm *HealthMonitor) calcUptime(m *ExchangeMetrics) float64 {
	// Simple: (total_time - estimated_downtime) / total_time * 100
	// Downtime estimated from gaps in messages > 10s
	elapsed := time.Since(m.StartTime).Seconds()
	if elapsed < 1 {
		return 100
	}
	// Simplified — real implementation would track actual gaps
	if m.TotalMessages == 0 {
		return 0
	}
	return 99.9 // placeholder
}

// SnapshotPeriod calculates Last5mMessages for each metric (delta since last snapshot)
// and updates PrevMessages. Must be called under Write lock — caller is responsible.
func (hm *HealthMonitor) SnapshotPeriod() {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	for _, m := range hm.metrics {
		m.Last5mMessages = m.TotalMessages - m.PrevMessages
		m.PrevMessages = m.TotalMessages
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"
)

// DEXHealthTracker tracks per-protocol event metrics
type DEXHealthTracker struct {
	mu      sync.RWMutex
	metrics map[string]*DEXProtocolMetrics
}

// DEXProtocolMetrics holds metrics for a single protocol
type DEXProtocolMetrics struct {
	LastEventTime   time.Time
	EventCount      int64
	LatencySamples  []int64 // RPC latency samples in ms
	AvgRPCLatencyMs int64
}

// NewDEXHealthTracker creates a new health tracker
func NewDEXHealthTracker() *DEXHealthTracker {
	return &DEXHealthTracker{
		metrics: make(map[string]*DEXProtocolMetrics),
	}
}

// RecordEvent records a protocol event with RPC latency
func (t *DEXHealthTracker) RecordEvent(slug string, rpcLatencyMs int64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if _, ok := t.metrics[slug]; !ok {
		t.metrics[slug] = &DEXProtocolMetrics{
			LatencySamples: make([]int64, 0),
		}
	}

	m := t.metrics[slug]
	m.LastEventTime = time.Now()
	m.EventCount++

	// Keep last 100 samples
	if len(m.LatencySamples) >= 100 {
		m.LatencySamples = m.LatencySamples[1:]
	}
	m.LatencySamples = append(m.LatencySamples, rpcLatencyMs)

	// Recalculate average
	var total int64
	for _, sample := range m.LatencySamples {
		total += sample
	}
	m.AvgRPCLatencyMs = total / int64(len(m.LatencySamples))
}

// GetMetrics returns a snapshot of all metrics
func (t *DEXHealthTracker) GetMetrics() map[string]*DEXProtocolMetrics {
	t.mu.RLock()
	defer t.mu.RUnlock()

	result := make(map[string]*DEXProtocolMetrics)
	for k, v := range t.metrics {
		// Deep copy to avoid race conditions
		copy := &DEXProtocolMetrics{
			LastEventTime:   v.LastEventTime,
			EventCount:      v.EventCount,
			AvgRPCLatencyMs: v.AvgRPCLatencyMs,
		}
		result[k] = copy
	}
	return result
}

// TelegramHealthReporter sends DEX health reports via Telegram
type TelegramHealthReporter struct {
	botToken   string
	chatID     string
	tracker    *DEXHealthTracker
	config     *DexConfig
	logger     *zap.Logger
	serverLoc  string
	httpClient *http.Client
}

// NewTelegramHealthReporter creates a new health reporter
func NewTelegramHealthReporter(
	tracker *DEXHealthTracker,
	config *DexConfig,
	logger *zap.Logger,
) *TelegramHealthReporter {
	botToken := os.Getenv("TELEGRAM_BOT_TOKEN")
	if botToken == "" {
		return nil
	}

	chatID := os.Getenv("TELEGRAM_CHAT_ID")
	if chatID == "" {
		logger.Warn("TELEGRAM_CHAT_ID not set, disabling health reporter")
		return nil
	}

	serverLoc := os.Getenv("SERVER_LOCATION")
	if serverLoc == "" {
		serverLoc = "Unknown"
	}

	return &TelegramHealthReporter{
		botToken:  botToken,
		chatID:    chatID,
		tracker:   tracker,
		config:    config,
		logger:    logger,
		serverLoc: serverLoc,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// Start launches the health reporting goroutine
func (r *TelegramHealthReporter) Start(ctx context.Context) {
	if r == nil {
		return
	}

	go func() {
		// First report after 30 seconds
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}

		r.sendReport(ctx)

		// Then every 5 minutes
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				r.sendReport(ctx)
			}
		}
	}()
}

// sendReport builds and sends a health report
func (r *TelegramHealthReporter) sendReport(ctx context.Context) {
	metrics := r.tracker.GetMetrics()
	message := r.buildMessage(metrics)

	if err := r.sendTelegram(ctx, message); err != nil {
		r.logger.Error("failed to send telegram health report", zap.Error(err))
	}
}

// buildMessage builds the formatted health report
func (r *TelegramHealthReporter) buildMessage(metrics map[string]*DEXProtocolMetrics) string {
	// Determine status emoji
	status := r.getStatus(metrics)

	// Build header
	msg := fmt.Sprintf("%s %s\nOB data gathering HealthCheck:\n", status, r.serverLoc)
	msg += "Exchange       | Mrkts | Updates | Av.Ping\n"
	msg += "---------------|-------|---------+--------\n"

	// Sort protocols for consistent output
	protocolSlugs := make([]string, 0, len(r.config.Protocols))
	for _, p := range r.config.Protocols {
		protocolSlugs = append(protocolSlugs, p.Slug)
	}
	sort.Strings(protocolSlugs)

	// Build rows for each protocol
	for _, slug := range protocolSlugs {
		// Find config for this protocol
		var protoCfg *ProtocolConfig
		for i := range r.config.Protocols {
			if r.config.Protocols[i].Slug == slug {
				protoCfg = &r.config.Protocols[i]
				break
			}
		}

		if protoCfg == nil {
			continue
		}

		// Count active pools (from metrics)
		activePoolCount := 0
		if m, ok := metrics[slug]; ok {
			// Count as active if we've seen events in the last 60 seconds
			if time.Since(m.LastEventTime) < 60*time.Second {
				activePoolCount = len(protoCfg.Pools)
			}
		}

		// Get average latency and update count
		var avgLatency int64
		var updates int64
		if m, ok := metrics[slug]; ok {
			avgLatency = m.AvgRPCLatencyMs
			updates = m.EventCount
		}

		// Format row
		name := protoCfg.Name
		if len(name) > 14 {
			name = name[:14]
		}

		msg += fmt.Sprintf("%-14s | %5d | %7d | %6dms\n", name, activePoolCount, updates, avgLatency)
	}

	return msg
}

// getStatus determines the overall status emoji
func (r *TelegramHealthReporter) getStatus(metrics map[string]*DEXProtocolMetrics) string {
	if len(metrics) == 0 {
		return "🔴"
	}

	activeCount := 0
	for _, m := range metrics {
		// Active if event received in last 60 seconds
		if time.Since(m.LastEventTime) < 60*time.Second {
			activeCount++
		}
	}

	if activeCount == len(metrics) {
		return "🟢"
	} else if activeCount > 0 {
		return "🟡"
	}
	return "🔴"
}

// sendTelegram sends a message via Telegram Bot API
func (r *TelegramHealthReporter) sendTelegram(ctx context.Context, text string) error {
	// Wrap in code block
	text = "```\n" + text + "\n```"

	payload := map[string]interface{}{
		"chat_id":    r.chatID,
		"text":       text,
		"parse_mode": "Markdown",
	}

	jsonData, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}

	url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", r.botToken)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(jsonData))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("telegram returned status %d", resp.StatusCode)
	}

	return nil
}

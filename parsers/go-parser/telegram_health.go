package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// TelegramHealthReporter — sends formatted health checks to Telegram
//
// Runs in a separate goroutine with a 5-minute reporting interval.
// Reports exchange health status: latency, active markets, and overall status.
// =============================================================================

type TelegramHealthReporter struct {
	healthMon   *HealthMonitor
	exchangeMap map[int]ExchangeConfig // exchange_id -> ExchangeConfig
	botToken    string
	chatID      string
	location    string
	logger      *zap.Logger
	mu          sync.RWMutex
}

// NewTelegramHealthReporter creates a reporter that sends health checks to Telegram
func NewTelegramHealthReporter(
	healthMon *HealthMonitor,
	exchangeMap map[int]ExchangeConfig,
	botToken string,
	chatID string,
	logger *zap.Logger,
) *TelegramHealthReporter {
	return &TelegramHealthReporter{
		healthMon:   healthMon,
		exchangeMap: exchangeMap,
		botToken:    botToken,
		chatID:      chatID,
		location:    os.Getenv("SERVER_LOCATION"),
		logger:      logger,
	}
}

// Start begins the periodic health reporting goroutine.
// If botToken is empty, no goroutine is started.
func (r *TelegramHealthReporter) Start(ctx context.Context) {
	if r.botToken == "" {
		r.logger.Info("telegram reporter disabled (TELEGRAM_BOT_TOKEN empty)")
		return
	}

	go func() {
		// Send first report after 30 seconds
		t := time.NewTimer(30 * time.Second)
		defer t.Stop()

		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.sendReport(ctx)
		}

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

// sendReport builds and sends the health check message
func (r *TelegramHealthReporter) sendReport(ctx context.Context) {
	// Snapshot period counters before building message
	r.healthMon.SnapshotPeriod()

	msg := r.buildMessage()
	if msg == "" {
		return
	}

	if err := r.sendTelegram(ctx, msg); err != nil {
		r.logger.Error("failed to send telegram health report", zap.Error(err))
	}
}

// buildMessage constructs the formatted health check message
func (r *TelegramHealthReporter) buildMessage() string {
	r.healthMon.mu.RLock()
	defer r.healthMon.mu.RUnlock()

	// Determine overall status
	overallStatus := r.calcOverallStatus()

	// Build message header
	location := r.location
	if location == "" {
		location = "Unknown"
	}
	msg := fmt.Sprintf("%s %s\n", overallStatus, location)
	msg += "Parser HealthCheck:\n"
	msg += "<pre>\n"
	msg += fmt.Sprintf("%-15s | %5s | %7s | %6s | %6s | %4s\n", "Exchange", "Pairs", "Upd/m", "Last5m", "Ping", "Rcon")
	msg += "----------------+-------+-------+--------+--------+------\n"

	// Collect rows for all market-type combinations
	type Row struct {
		displayName string
		pairs       int
		updPerMin   int64
		last5m      int64
		pingMs      string
		reconn      int32
	}

	var rows []Row

	// Iterate over healthMon.metrics (keyed by "exchangeID:marketType")
	for key, metrics := range r.healthMon.metrics {
		// Parse composite key
		parts := strings.SplitN(key, ":", 2)
		if len(parts) != 2 {
			continue
		}

		exchangeID, err := strconv.Atoi(parts[0])
		if err != nil {
			continue
		}
		marketType := parts[1]

		// Look up exchange name from exchangeMap
		exchCfg, ok := r.exchangeMap[exchangeID]
		if !ok {
			continue
		}

		// Display name: "Binance SPOT"
		displayName := fmt.Sprintf("%s %s", exchCfg.Name, marketType)

		// Count pairs for this market type (YAML keys are lowercase: "spot"/"perp")
		pairCount := 0
		if marketCfg, ok := exchCfg.Markets[strings.ToLower(marketType)]; ok {
			pairCount = len(marketCfg.Pairs)
		}

		// Updates per minute
		uptimeMinutes := time.Since(metrics.StartTime).Minutes()
		if uptimeMinutes < 1 {
			uptimeMinutes = 1
		}
		updPerMin := int64(float64(metrics.TotalMessages) / uptimeMinutes)

		// Ping: average latency in ms
		pingMs := "-"
		avgLatency := r.healthMon.calcAvgLatency(metrics)
		if avgLatency > 0 {
			pingMs = fmt.Sprintf("%dms", avgLatency/1000) // convert us to ms
		}

		// V14: reconnect count from connection tracker
		var reconn int32
		if state, ok := GlobalConnTracker.GetState(exchCfg.Slug, strings.ToLower(marketType)); ok {
			reconn = state.ReconnectCount
		}

		rows = append(rows, Row{
			displayName: displayName,
			pairs:       pairCount,
			updPerMin:   updPerMin,
			last5m:      metrics.Last5mMessages,
			pingMs:      pingMs,
			reconn:      reconn,
		})
	}

	// Sort rows alphabetically by display name for consistent ordering
	sort.Slice(rows, func(i, j int) bool {
		return rows[i].displayName < rows[j].displayName
	})

	// Format rows
	for _, row := range rows {
		line := fmt.Sprintf("%-15s | %5d | %7d | %6d | %6s | %4d\n", row.displayName, row.pairs, row.updPerMin, row.last5m, row.pingMs, row.reconn)
		msg += line
	}

	msg += "</pre>"
	return msg
}

// calcOverallStatus determines the emoji based on all exchanges and market types
func (r *TelegramHealthReporter) calcOverallStatus() string {
	if len(r.healthMon.metrics) == 0 {
		return "🟡"
	}

	allDead := true
	anyDead := false

	for _, metrics := range r.healthMon.metrics {
		if time.Since(metrics.LastMessageTime) > 60*time.Second {
			anyDead = true
		} else {
			allDead = false
		}
	}

	if allDead {
		return "🔴" // All dead
	}
	if anyDead {
		return "🟡" // Some dead
	}
	return "🟢" // All healthy
}

// sendTelegram sends the message via Telegram Bot API
func (r *TelegramHealthReporter) sendTelegram(ctx context.Context, message string) error {
	url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", r.botToken)

	payload := map[string]interface{}{
		"chat_id":    r.chatID,
		"text":       message,
		"parse_mode": "HTML",
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// Create HTTP client with 10-second timeout
	client := &http.Client{
		Timeout: 10 * time.Second,
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("telegram api returned status %d", resp.StatusCode)
	}

	return nil
}

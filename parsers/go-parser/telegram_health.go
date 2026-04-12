package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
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
	msg += "OB data gathering HealthCheck:\n"
	msg += "```\n"
	msg += fmt.Sprintf("%-11s | %5s | %7s | %8s\n", "Exchange", "Mrkts", "Updates", "Av.Ping")
	msg += "-----------+-------+---------+--------\n"

	// Collect metrics for each exchange in the config
	// Sort by exchange ID to ensure consistent order
	exchangeIDs := make([]int, 0, len(r.exchangeMap))
	for id := range r.exchangeMap {
		exchangeIDs = append(exchangeIDs, id)
	}
	// Simple sort for consistent ordering
	for i := 0; i < len(exchangeIDs); i++ {
		for j := i + 1; j < len(exchangeIDs); j++ {
			if exchangeIDs[j] < exchangeIDs[i] {
				exchangeIDs[i], exchangeIDs[j] = exchangeIDs[j], exchangeIDs[i]
			}
		}
	}

	for _, exchangeID := range exchangeIDs {
		exchCfg := r.exchangeMap[exchangeID]
		metrics, ok := r.healthMon.metrics[exchangeID]

		// Count markets: sum all pairs across all market types
		marketCount := 0
		for _, marketCfg := range exchCfg.Markets {
			marketCount += len(marketCfg.Pairs)
		}
		// Fall back to legacy Pairs if no Markets
		if marketCount == 0 && len(exchCfg.Pairs) > 0 {
			marketCount = len(exchCfg.Pairs)
		}

		// Determine if exchange is active (recent data within 60s)
		activeMarkets := 0
		if ok && time.Since(metrics.LastMessageTime) <= 60*time.Second {
			activeMarkets = marketCount
		}

		// Calculate average latency in ms
		latencyMs := ""
		if ok {
			avgLatency := r.healthMon.calcAvgLatency(metrics)
			if avgLatency > 0 {
				latencyMs = fmt.Sprintf("%dms", avgLatency/1000) // convert us to ms
			} else {
				latencyMs = "N/A"
			}
		} else {
			latencyMs = "N/A"
		}

		// Get total updates count
		var updates int64
		if ok {
			updates = metrics.TotalMessages
		}

		// Format row
		row := fmt.Sprintf("%-11s | %5d | %7d | %8s\n", exchCfg.Name, activeMarkets, updates, latencyMs)
		msg += row
	}

	msg += "```"
	return msg
}

// calcOverallStatus determines the emoji based on all exchanges
func (r *TelegramHealthReporter) calcOverallStatus() string {
	if len(r.exchangeMap) == 0 {
		return "🟡"
	}

	allDead := true
	anyDead := false

	for _, exchangeID := range r.getExchangeIDs() {
		metrics, ok := r.healthMon.metrics[exchangeID]
		if !ok || time.Since(metrics.LastMessageTime) > 60*time.Second {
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

// getExchangeIDs returns sorted list of exchange IDs
func (r *TelegramHealthReporter) getExchangeIDs() []int {
	ids := make([]int, 0, len(r.exchangeMap))
	for id := range r.exchangeMap {
		ids = append(ids, id)
	}
	// Sort for consistency
	for i := 0; i < len(ids); i++ {
		for j := i + 1; j < len(ids); j++ {
			if ids[j] < ids[i] {
				ids[i], ids[j] = ids[j], ids[i]
			}
		}
	}
	return ids
}

// sendTelegram sends the message via Telegram Bot API
func (r *TelegramHealthReporter) sendTelegram(ctx context.Context, message string) error {
	url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", r.botToken)

	payload := map[string]interface{}{
		"chat_id":    r.chatID,
		"text":       message,
		"parse_mode": "Markdown",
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

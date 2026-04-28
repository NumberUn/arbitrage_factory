package main

import (
	"fmt"
	"net/http"
	"net/url"
	"time"

	"go.uber.org/zap"
)

type TelegramReporter struct {
	botToken   string
	chatID     string
	httpClient *http.Client
	log        *zap.Logger
	limiter    <-chan time.Time
}

// NewTelegramReporter creates a new Telegram reporter. Returns nil if botToken or chatID is empty.
func NewTelegramReporter(botToken, chatID string, log *zap.Logger) *TelegramReporter {
	if botToken == "" || chatID == "" {
		log.Warn("Telegram bot token or chat ID is empty, disabling Telegram reporting")
		return nil
	}

	return &TelegramReporter{
		botToken:   botToken,
		chatID:     chatID,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		log:        log,
		limiter:    time.Tick(1 * time.Second),
	}
}

// SendTradeReport formats and sends a trade report via Telegram (non-blocking).
func (tr *TelegramReporter) SendTradeReport(record TradeRecord) {
	if tr == nil {
		return
	}

	go func() {
		// Wait for rate limiter
		<-tr.limiter

		// Format the trade report message
		message := fmt.Sprintf(
			"🔄 *ARB TRADE*\n"+
				"Pair: `%s`\n"+
				"Buy: `%s` @ %.2f → %.2f (slip: %+.2f bps)\n"+
				"Sell: `%s` @ %.2f → %.2f (slip: %+.2f bps)\n"+
				"Size: %.6f / %.6f\n"+
				"━━━━━━━━━━━━━━━\n"+
				"Expected: %.1f bps → Real: %.1f bps\n"+
				"P&L: %+.2f USD\n"+
				"━━━━━━━━━━━━━━━\n"+
				"⏱ Detect→Order: %dms\n"+
				"⏱ Buy RTT: %dms | Sell RTT: %dms\n"+
				"🕐 %s UTC",
			record.Pair,
			record.BuyExch, record.ExpBuyPrice, record.ActBuyPrice, record.BuySlippageBps,
			record.SellExch, record.ExpSellPrice, record.ActSellPrice, record.SellSlippageBps,
			record.BuyFilledSize, record.SellFilledSize,
			record.ExpNetBps, record.RealizedBps,
			record.RealizedUSD,
			record.DetectToOrderMs,
			record.BuyOrderMs, record.SellOrderMs,
			record.Timestamp.UTC().Format("2006-01-02 15:04:05"),
		)

		if err := tr.sendMessage(message); err != nil {
			tr.log.Error("failed to send Telegram trade report", zap.Error(err))
		}
	}()
}

// SendCriticalAlert sends a high-priority alert message synchronously and returns the
// send error (if any). Used by the naked-position safety net so the caller knows
// whether the alert reached Telegram before persisting the incident row.
// Returns nil immediately if reporter is nil (Telegram disabled).
func (tr *TelegramReporter) SendCriticalAlert(text string) error {
	if tr == nil {
		return nil
	}
	return tr.sendMessage(text)
}

// sendMessage sends a message via Telegram Bot API. Logs errors but doesn't return them.
func (tr *TelegramReporter) sendMessage(text string) error {
	apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", tr.botToken)

	// Build form data
	data := url.Values{
		"chat_id":    {tr.chatID},
		"text":       {text},
		"parse_mode": {"Markdown"},
	}

	// Send POST request
	resp, err := tr.httpClient.PostForm(apiURL, data)
	if err != nil {
		return fmt.Errorf("failed to post to Telegram API: %w", err)
	}
	defer resp.Body.Close()

	// Check response status
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Telegram API returned status %d", resp.StatusCode)
	}

	return nil
}

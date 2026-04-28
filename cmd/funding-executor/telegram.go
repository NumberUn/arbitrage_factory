package main

import (
	"fmt"
	"net/http"
	"net/url"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Telegram reporter (minimal)
//
// Two methods: SendNotification (routine), SendCriticalAlert (urgent close /
// safety-net incident). Copied from trader/telegram.go and trimmed.
// =============================================================================

type Telegram struct {
	botToken   string
	chatID     string
	httpClient *http.Client
	log        *zap.Logger
}

// NewTelegram returns nil (no-op) if either token or chat ID is empty.
func NewTelegram(botToken, chatID string, log *zap.Logger) *Telegram {
	if botToken == "" || chatID == "" {
		log.Warn("telegram disabled (missing token or chat id)")
		return nil
	}
	return &Telegram{
		botToken:   botToken,
		chatID:     chatID,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		log:        log,
	}
}

// SendNotification sends a routine message (funding event, status update).
func (t *Telegram) SendNotification(text string) {
	if t == nil {
		return
	}
	if err := t.send(text); err != nil {
		t.log.Error("telegram notification failed", zap.Error(err))
	}
}

// SendCriticalAlert sends a high-priority synchronous alert and returns the
// send error (if any). Used by safety net + URGENT close paths.
func (t *Telegram) SendCriticalAlert(text string) error {
	if t == nil {
		return nil
	}
	return t.send(text)
}

func (t *Telegram) send(text string) error {
	apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", t.botToken)
	data := url.Values{
		"chat_id":    {t.chatID},
		"text":       {text},
		"parse_mode": {"Markdown"},
	}
	resp, err := t.httpClient.PostForm(apiURL, data)
	if err != nil {
		return fmt.Errorf("telegram post: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("telegram api status %d", resp.StatusCode)
	}
	return nil
}

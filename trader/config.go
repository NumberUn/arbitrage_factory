package main

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// =============================================================================
// Configuration — loaded from YAML + environment variables
//
// API keys come from environment, not config files.
// =============================================================================

// Config is the top-level trading bot configuration
type Config struct {
	// Pairs to monitor for arbitrage (normalized form)
	Pairs []string `yaml:"pairs"` // ["SOL/$", "ETH/$", "BTC/$", ...]

	// Exchange-specific settings
	Exchanges map[string]ExchangeConfig `yaml:"exchanges"`

	// Strategy parameters
	Strategy StrategyConfig `yaml:"strategy"`

	// Telegram alerts
	Telegram TelegramConfig `yaml:"telegram"`
}

// ExchangeConfig holds per-exchange settings
type ExchangeConfig struct {
	Enabled    bool    `yaml:"enabled"`
	TakerFee   float64 `yaml:"taker_fee_bps"`  // e.g. 5.0
	MakerFee   float64 `yaml:"maker_fee_bps"`  // e.g. 2.0
	MaxPosition float64 `yaml:"max_position_usd"` // Max position size in USD per pair
	// Symbol overrides: normalized pair → exchange symbol
	// If empty, client uses its own default mapping
	Symbols    map[string]string `yaml:"symbols"`
}

// StrategyConfig holds forward-only taker parameters
type StrategyConfig struct {
	MinNetBps       float64 `yaml:"min_net_bps"`        // Minimum net spread to trigger (e.g. 5.0)
	MinDepthUSD     float64 `yaml:"min_depth_usd"`      // Minimum executable depth (e.g. 100)
	OrderSizeUSD    float64 `yaml:"order_size_usd"`     // Target order size per trade (e.g. 200)
	MaxOpenTrades   int     `yaml:"max_open_trades"`     // Max concurrent open positions
	CooldownMs      int     `yaml:"cooldown_ms"`         // Min milliseconds between trades on same pair
	RebalanceAfterN int     `yaml:"rebalance_after_n"`   // Rebalance positions after N one-sided trades
	MaxStalenessMs  int     `yaml:"max_staleness_ms"`   // Max age of TOB data in milliseconds before rejecting (e.g. 5000)
	MaxPositionUSD  float64 `yaml:"max_position_usd"`   // Max net position per pair per exchange in USD
}

// TelegramConfig for alert notifications
type TelegramConfig struct {
	BotToken string `yaml:"bot_token"` // Or use TELEGRAM_BOT_TOKEN env
	ChatID   string `yaml:"chat_id"`   // Or use TELEGRAM_CHAT_ID env
}

// LoadConfig reads config from a YAML file
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	cfg := &Config{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	return cfg, nil
}

// GetAPIKey reads an API key from environment variable
// Pattern: {EXCHANGE}_API_KEY, {EXCHANGE}_API_SECRET
func GetAPIKey(exchange string) (key, secret string) {
	prefix := exchange // "DERIBIT", "DYDX", "BITMEX"
	key = os.Getenv(prefix + "_API_KEY")
	secret = os.Getenv(prefix + "_API_SECRET")
	return
}

package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// T-097 — auto-sizing + auto-open configuration loaded from env.
//
// Env vars (all optional except where noted):
//
//   FUNDING_ARB_DEFAULT_LEVERAGE          int,    default 5  (range [1, maxLeverage])
//   FUNDING_ARB_CAPITAL_BUFFER_PCT        float,  default 0.7 (range (0, 1))
//   FUNDING_ARB_MIN_NOTIONAL_USD          float,  default 20
//   FUNDING_ARB_MAX_NOTIONAL_USD          float,  default 10000
//   FUNDING_ARB_AUTO_OPEN_ENABLED         bool,   default false (must opt-in)
//   FUNDING_ARB_AUTO_OPEN_COMBO           string, default "dydx-bitmex-eth-e"
//   FUNDING_ARB_AUTO_OPEN_MIN_APR_PCT     float,  default 20.0
//   FUNDING_ARB_AUTO_OPEN_CHECK_MIN       int,    default 5  (minutes)
//   FUNDING_ARB_AUTO_OPEN_REOPEN_COOLDOWN_H int,  default 4  (hours)
// =============================================================================

// AutoConfig holds env-driven defaults for auto-sizing and the auto-open loop.
type AutoConfig struct {
	DefaultLeverage        int
	CapitalBufferPct       float64
	MinNotionalUSD         float64
	MaxNotionalUSD         float64
	AutoOpenEnabled        bool
	AutoOpenCombo          string
	AutoOpenMinAPRPct      float64
	AutoOpenCheckInterval  time.Duration
	AutoOpenReopenCooldown time.Duration
}

// loadAutoConfig reads env vars and returns the populated AutoConfig.
func loadAutoConfig() AutoConfig {
	return AutoConfig{
		DefaultLeverage:        envInt("FUNDING_ARB_DEFAULT_LEVERAGE", 5),
		CapitalBufferPct:       envFloat("FUNDING_ARB_CAPITAL_BUFFER_PCT", 0.7),
		MinNotionalUSD:         envFloat("FUNDING_ARB_MIN_NOTIONAL_USD", 20),
		MaxNotionalUSD:         envFloat("FUNDING_ARB_MAX_NOTIONAL_USD", 10000),
		AutoOpenEnabled:        envBool("FUNDING_ARB_AUTO_OPEN_ENABLED", false),
		AutoOpenCombo:          envString("FUNDING_ARB_AUTO_OPEN_COMBO", comboDYDXBitMEXETHE),
		AutoOpenMinAPRPct:      envFloat("FUNDING_ARB_AUTO_OPEN_MIN_APR_PCT", 20.0),
		AutoOpenCheckInterval:  time.Duration(envInt("FUNDING_ARB_AUTO_OPEN_CHECK_MIN", 5)) * time.Minute,
		AutoOpenReopenCooldown: time.Duration(envInt("FUNDING_ARB_AUTO_OPEN_REOPEN_COOLDOWN_H", 4)) * time.Hour,
	}
}

// validate checks AutoConfig invariants. Returns an error describing the first
// invalid field, or nil if everything is in range.
func (c AutoConfig) validate() error {
	if c.DefaultLeverage < 1 || c.DefaultLeverage > maxLeverage {
		return fmt.Errorf("FUNDING_ARB_DEFAULT_LEVERAGE out of range [1,%d]: got %d",
			maxLeverage, c.DefaultLeverage)
	}
	if c.CapitalBufferPct <= 0 || c.CapitalBufferPct >= 1 {
		return fmt.Errorf("FUNDING_ARB_CAPITAL_BUFFER_PCT must be in (0,1): got %.4f",
			c.CapitalBufferPct)
	}
	if c.MinNotionalUSD <= 0 {
		return fmt.Errorf("FUNDING_ARB_MIN_NOTIONAL_USD must be > 0: got %.2f",
			c.MinNotionalUSD)
	}
	if c.MaxNotionalUSD <= c.MinNotionalUSD {
		return fmt.Errorf("FUNDING_ARB_MAX_NOTIONAL_USD (%.2f) must be > MinNotionalUSD (%.2f)",
			c.MaxNotionalUSD, c.MinNotionalUSD)
	}
	if c.AutoOpenMinAPRPct <= 0 {
		return fmt.Errorf("FUNDING_ARB_AUTO_OPEN_MIN_APR_PCT must be > 0: got %.2f",
			c.AutoOpenMinAPRPct)
	}
	if c.AutoOpenCheckInterval < 30*time.Second {
		return fmt.Errorf("FUNDING_ARB_AUTO_OPEN_CHECK_MIN too small: got %s", c.AutoOpenCheckInterval)
	}
	if c.AutoOpenReopenCooldown < 0 {
		return fmt.Errorf("FUNDING_ARB_AUTO_OPEN_REOPEN_COOLDOWN_H must be >= 0: got %s",
			c.AutoOpenReopenCooldown)
	}
	if c.AutoOpenCombo == "" {
		return fmt.Errorf("FUNDING_ARB_AUTO_OPEN_COMBO must be non-empty")
	}
	if _, err := resolveCombo(c.AutoOpenCombo); err != nil {
		return fmt.Errorf("FUNDING_ARB_AUTO_OPEN_COMBO unknown: %w", err)
	}
	return nil
}

// logAutoConfig emits a structured INFO line summarising the loaded config.
func logAutoConfig(log *zap.Logger, c AutoConfig) {
	log.Info("loaded auto-config",
		zap.Int("default_leverage", c.DefaultLeverage),
		zap.Float64("buffer_pct", c.CapitalBufferPct),
		zap.Float64("min_notional_usd", c.MinNotionalUSD),
		zap.Float64("max_notional_usd", c.MaxNotionalUSD),
		zap.Bool("auto_open_enabled", c.AutoOpenEnabled),
		zap.String("auto_open_combo", c.AutoOpenCombo),
		zap.Float64("auto_open_min_apr_pct", c.AutoOpenMinAPRPct),
		zap.Duration("auto_open_check_interval", c.AutoOpenCheckInterval),
		zap.Duration("auto_open_reopen_cooldown", c.AutoOpenReopenCooldown),
	)
}

// envBool returns parsed bool ("1"/"true"/"yes" → true, default otherwise).
func envBool(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	switch v {
	case "1", "true", "TRUE", "True", "yes", "YES":
		return true
	case "0", "false", "FALSE", "False", "no", "NO":
		return false
	}
	if b, err := strconv.ParseBool(v); err == nil {
		return b
	}
	return def
}

// envString returns os.Getenv or default if empty.
func envString(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}

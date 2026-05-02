package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// daily-report-runner — one-shot daily arb report binary (T-088b).
//
// Designed to be invoked from scripts/run_daily_quarantine.sh after the
// parser + funding-scout have been stopped, so the heavy 24h aggregation
// has the Postgres host to itself.
//
// Reads env vars:
//   POSTGRES_HOST, POSTGRES_PORT, POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB
//   TELEGRAM_BOT_TOKEN, TELEGRAM_REPORT_CHAT_ID (or TELEGRAM_TRADE_CHAT_ID,
//     or TELEGRAM_CHAT_ID — fallback chain matches parser behaviour)
//   SERVER_LOCATION (optional; appears in the report header)
//
// Exits 0 on success, non-zero on failure. There is no retry/loop — the
// orchestrator script handles restart of stopped containers.
// =============================================================================

func main() {
	log, err := zap.NewProduction()
	if err != nil {
		fmt.Fprintf(os.Stderr, "logger init: %v\n", err)
		os.Exit(1)
	}
	defer log.Sync()

	log.Info("daily-report-runner starting", zap.String("version", "0.1.0"))

	// ── env ──────────────────────────────────────────────────────────────────
	pgHost := mustEnv("POSTGRES_HOST")
	pgPort := mustEnv("POSTGRES_PORT")
	pgUser := mustEnv("POSTGRES_USER")
	pgPass := mustEnv("POSTGRES_PASSWORD")
	pgDB := mustEnv("POSTGRES_DB")
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable",
		pgUser, pgPass, pgHost, pgPort, pgDB)

	tgToken := os.Getenv("TELEGRAM_BOT_TOKEN")
	// Daily reports go to the report chat, not the funding chat.
	tgChat := firstNonEmpty(
		os.Getenv("TELEGRAM_REPORT_CHAT_ID"),
		os.Getenv("TELEGRAM_TRADE_CHAT_ID"),
		os.Getenv("TELEGRAM_CHAT_ID"),
	)

	location := os.Getenv("SERVER_LOCATION")
	if location == "" {
		location = "Unknown"
	}

	// ── connect ──────────────────────────────────────────────────────────────
	// Outer context is generous (6h) — analyzer enforces its own timeouts.
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour)
	defer cancel()

	pg, err := NewPGConn(ctx, dsn, log)
	if err != nil {
		log.Fatal("postgres connect", zap.Error(err))
	}
	defer pg.Close()

	// ── run ──────────────────────────────────────────────────────────────────
	analyzer := NewDailyAnalyzer(pg.Pool(), log)
	report, err := analyzer.RunDailyReport(ctx)
	if err != nil {
		log.Error("daily report failed", zap.Error(err))
		os.Exit(1)
	}
	report.Location = location
	report.ServerLocation = location

	log.Info("daily report data ready",
		zap.Int("opportunities", len(report.Opportunities)),
		zap.Int("quality_rows", len(report.Quality)),
		zap.Time("period_start", report.PeriodStart),
		zap.Time("period_end", report.PeriodEnd),
	)

	// ── render + send ────────────────────────────────────────────────────────
	if tgToken == "" || tgChat == "" {
		log.Warn("telegram disabled — token or chat id missing; skipping send",
			zap.Bool("has_token", tgToken != ""),
			zap.Bool("has_chat", tgChat != ""),
		)
		return
	}

	html := renderHTMLToBytes(report)
	filename := fmt.Sprintf("scout_arb_daily_%s.html",
		report.PeriodStart.UTC().Format("20060102_1504"),
	)
	caption := fmt.Sprintf("🔭 Scout Arb Report — Daily · %s · %d opportunities",
		report.Location,
		countValidOpps(report.Opportunities),
	)

	if err := sendTelegramDocument(ctx, tgToken, tgChat, filename, caption, html); err != nil {
		log.Error("failed to send daily HTML report", zap.Error(err))
		os.Exit(1)
	}
	log.Info("daily HTML report sent",
		zap.String("filename", filename),
		zap.Int("bytes", len(html)),
	)
}

// countValidOpps counts opportunities with positive net spread in either direction.
func countValidOpps(opps []ArbOpportunity) int {
	n := 0
	for _, o := range opps {
		if o.NetAB > 0 || o.NetBA > 0 {
			n++
		}
	}
	return n
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		fmt.Fprintf(os.Stderr, "missing required env var: %s\n", key)
		os.Exit(1)
	}
	return v
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

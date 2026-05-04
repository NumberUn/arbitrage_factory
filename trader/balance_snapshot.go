package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"go.uber.org/zap"
)

// balanceSnapshotRow is the per-venue NDJSON record emitted by RunBalanceSnapshot.
type balanceSnapshotRow struct {
	Exchange      string             `json:"exchange"`
	Currency      string             `json:"currency"`
	TotalUSD      float64            `json:"total_usd"`
	FreeUSD       float64            `json:"free_usd"`
	InPositionUSD float64            `json:"in_position_usd"`
	Breakdown     map[string]float64 `json:"breakdown"`
	PolledAt      string             `json:"polled_at"`
	Source        string             `json:"source"`
	HasSpot       bool               `json:"has_spot"`
	Error         string             `json:"error,omitempty"`
}

// sourceForExchange returns the canonical source identifier for a venue.
func sourceForExchange(name string) string {
	switch name {
	case "bitmex":
		return "bitmex_v1_user_margin"
	case "bingx":
		return "bingx_v1_account"
	case "mexc":
		return "mexc_v3_account"
	case "toobit":
		return "toobit_v1_account"
	case "deribit":
		return "deribit_private_get_account_summary"
	case "dydx":
		return "dydx_indexer_v4_subaccounts"
	default:
		return name + "_get_balance"
	}
}

// RunBalanceSnapshot queries every exchange's balance and writes one NDJSON
// line per venue to stdout. Returns 0 if at least one venue succeeded, 1 if
// all venues failed.
func RunBalanceSnapshot(ctx context.Context, exchanges map[string]Exchange, log *zap.Logger) int {
	// Stable iteration order.
	names := make([]string, 0, len(exchanges))
	for name := range exchanges {
		names = append(names, name)
	}
	sort.Strings(names)

	successCount := 0

	for _, name := range names {
		exch := exchanges[name]
		polledAt := time.Now().UTC().Format(time.RFC3339)

		// Per-venue timeout so one slow exchange does not stall the whole run.
		venueCtx, cancel := context.WithTimeout(ctx, 15*time.Second)

		// Pick the right perp currency.
		currency := "USDT"
		if name == "bitmex" {
			currency = "USDt"
		}

		row := balanceSnapshotRow{
			Exchange:  name,
			Breakdown: make(map[string]float64),
			PolledAt:  polledAt,
			Source:    sourceForExchange(name),
		}

		bal, err := exch.GetBalance(venueCtx, currency)
		cancel()

		if err != nil {
			log.Info("balance snapshot: failed",
				zap.String("exchange", name),
				zap.Error(err),
			)
			row.Currency = currency
			row.Error = err.Error()
			emitRow(row)
			continue
		}

		// Convert to USD.
		totalUSD := bal.Total
		freeUSD := bal.Available
		if bal.Currency == "XBt" {
			totalUSD = bal.Total * btcRoughUSD
			freeUSD = bal.Available * btcRoughUSD
		}
		inPositionUSD := totalUSD - freeUSD
		if inPositionUSD < 0 {
			inPositionUSD = 0
		}

		row.Currency = bal.Currency
		row.TotalUSD = totalUSD
		row.FreeUSD = freeUSD
		row.InPositionUSD = inPositionUSD
		row.Breakdown[bal.Currency] = bal.Total

		// Attempt spot balance if the exchange implements SpotBalancer.
		if sb, ok := exch.(SpotBalancer); ok {
			row.HasSpot = true
			spotCtx, spotCancel := context.WithTimeout(ctx, 15*time.Second)
			spotBal, spotErr := sb.GetSpotBalance(spotCtx, "USDT")
			spotCancel()
			if spotErr != nil {
				log.Info("balance snapshot: spot balance failed",
					zap.String("exchange", name),
					zap.Error(spotErr),
				)
			} else if spotBal != nil {
				row.TotalUSD += spotBal.Total
				row.FreeUSD += spotBal.Available
				// Merge spot breakdown: add to existing key or create new.
				row.Breakdown[spotBal.Currency] += spotBal.Total
				// Recompute in-position after adding spot.
				inPos := row.TotalUSD - row.FreeUSD
				if inPos < 0 {
					inPos = 0
				}
				row.InPositionUSD = inPos
			}
		}

		log.Info("balance snapshot: collected",
			zap.String("exchange", name),
			zap.Float64("total_usd", row.TotalUSD),
			zap.Float64("free_usd", row.FreeUSD),
			zap.Bool("has_spot", row.HasSpot),
		)

		emitRow(row)
		successCount++
	}

	if successCount >= 1 {
		return 0
	}
	return 1
}

// emitRow marshals a row to JSON and prints it to stdout (NDJSON format).
func emitRow(row balanceSnapshotRow) {
	b, err := json.Marshal(row)
	if err != nil {
		// Fallback: emit a minimal error row so the line count stays correct.
		fmt.Printf(`{"exchange":%q,"error":"marshal failed: %s"}%s`, row.Exchange, err.Error(), "\n")
		return
	}
	fmt.Println(string(b))
}

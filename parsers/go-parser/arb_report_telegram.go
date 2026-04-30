package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"
)

// FormatHourlyReport builds the Telegram message from a HourlyReport
func FormatHourlyReport(report *HourlyReport) string {
	var buf bytes.Buffer

	// Header
	reportType := report.ReportType
	if reportType == "" {
		reportType = "Hourly"
	}
	buf.WriteString(fmt.Sprintf("📊 %s Arb Report — %s\n", reportType, report.Location))

	if report.ReportType == "Daily" {
		buf.WriteString(fmt.Sprintf("Period: %s 00:00 — %s 00:00 UTC\n\n",
			report.PeriodStart.Format("2006-01-02"),
			report.PeriodEnd.Format("2006-01-02"),
		))
	} else {
		buf.WriteString(fmt.Sprintf("Period: %s-%s UTC | %s\n\n",
			report.PeriodStart.Format("15:04"),
			report.PeriodEnd.Format("15:04"),
			report.PeriodStart.Format("2006-01-02"),
		))
	}

	// Data Quality Section
	buf.WriteString("═══ DATA QUALITY ═══\n")
	buf.WriteString("<pre>\n")
	buf.WriteString("Exchange        | Snaps |  Gaps | Stale | P50lat\n")
	buf.WriteString("----------------+-------+-------+-------+-------\n")

	for _, row := range report.Quality {
		exchName := row.ExchangeName
		if len(exchName) > 15 {
			exchName = exchName[:15]
		}
		padding := strings.Repeat(" ", 15-len(exchName))

		snaps := formatCount(row.Snapshots)
		gaps := row.GapSeconds
		stale := row.StalePairs
		lat := formatLatency(row.LatencyP50Us)

		buf.WriteString(fmt.Sprintf("%s%s | %6s | %5d | %5d | %5s\n",
			exchName, padding, snaps, gaps, stale, lat,
		))
	}
	buf.WriteString("</pre>\n\n")

	// Opportunities Section
	if len(report.Opportunities) == 0 {
		buf.WriteString("═══ ARB OPPORTUNITIES ═══\n")
		buf.WriteString(fmt.Sprintf("No arbitrage opportunities found (0 pairs with net spread &gt; 0).\n"))
		buf.WriteString(fmt.Sprintf("Analyzed %d cross-exchange pair combinations.\n\n", report.TotalPairsAnalyzed))
	} else {
		// Filter and sort opportunities with net > 0.
		// Skip SPOT↔SPOT pairs entirely — we don't trade unhedgeable arb.
		var validOpps []ArbOpportunity
		for _, opp := range report.Opportunities {
			if opp.ExchAMarket == "SPOT" && opp.ExchBMarket == "SPOT" {
				continue
			}
			if opp.NetAB > 0 || opp.NetBA > 0 {
				validOpps = append(validOpps, opp)
			}
		}

		buf.WriteString("═══ ARB OPPORTUNITIES (net &gt; 0%) ═══\n")
		buf.WriteString("<pre>\n")
		buf.WriteString("Pair     | Direction     |  Net  | Spread | Depth\n")
		buf.WriteString("---------+---------------+-------+--------+------\n")

		// Show up to 10 opportunities
		for i := 0; i < len(validOpps) && i < 10; i++ {
			opp := validOpps[i]
			pair := normalizePairForDisplay(opp.NormPair)
			if len(pair) > 8 {
				pair = pair[:8]
			}
			pairPad := strings.Repeat(" ", 8-len(pair))

			// Direction AB
			if opp.NetAB > 0 {
				dirAB := fmt.Sprintf("%s→%s",
					abbreviateExchange(opp.ExchAName),
					abbreviateExchange(opp.ExchBName),
				)
				if len(dirAB) > 14 {
					dirAB = dirAB[:14]
				}
				dirPad := strings.Repeat(" ", 14-len(dirAB))
				netStr := formatNet(opp.NetAB)
				spreadStr := fmt.Sprintf("%.3f%%", opp.SpreadABMean/100)
				depthStr := formatDepth(math.Min(opp.AvgDepthAUSD, opp.AvgDepthBUSD))

				buf.WriteString(fmt.Sprintf("%s%s | %s%s | %6s | %7s | %s\n",
					pair, pairPad, dirAB, dirPad, netStr, spreadStr, depthStr,
				))
			}

			// Direction BA
			if opp.NetBA > 0 {
				dirBA := fmt.Sprintf("%s→%s",
					abbreviateExchange(opp.ExchBName),
					abbreviateExchange(opp.ExchAName),
				)
				if len(dirBA) > 14 {
					dirBA = dirBA[:14]
				}
				dirPad := strings.Repeat(" ", 14-len(dirBA))
				netStr := formatNet(opp.NetBA)
				spreadStr := fmt.Sprintf("%.3f%%", opp.SpreadBAMean/100)
				depthStr := formatDepth(math.Min(opp.AvgDepthAUSD, opp.AvgDepthBUSD))

				buf.WriteString(fmt.Sprintf("%s%s | %s%s | %6s | %7s | %s\n",
					pair, pairPad, dirBA, dirPad, netStr, spreadStr, depthStr,
				))
			}
		}
		buf.WriteString("</pre>\n\n")

		// Fee line
		buf.WriteString("Fees: ")
		fees := extractAndFormatFees(validOpps)
		buf.WriteString(fees)
		buf.WriteString("\n\n")

		// Top Details Section
		buf.WriteString("═══ TOP DETAILS ═══\n")
		topOpps := getTopOpportunities(validOpps, 3)
		for idx, opp := range topOpps {
			buf.WriteString(fmt.Sprintf("#%d %s | %s %s → %s %s\n",
				idx+1,
				opp.NormPair,
				opp.ExchAName,
				opp.ExchAMarket,
				opp.ExchBName,
				opp.ExchBMarket,
			))

			grossAB := opp.SpreadABMean
			netAB := opp.NetAB
			countAB := opp.SpreadABCount

			if netAB > 0 {
				buf.WriteString(fmt.Sprintf("   Gross: +%.3f%% → Net: +%.3f%% (%d/3600 sec)\n",
					grossAB/100, netAB/100, countAB,
				))
				buf.WriteString(fmt.Sprintf("   Depth: %s / %s | %s↔%s\n",
					formatDepth(opp.AvgDepthAUSD),
					formatDepth(opp.AvgDepthBUSD),
					opp.ExchAMarket,
					opp.ExchBMarket,
				))
				if opp.QuoteMismatch {
					buf.WriteString("   ⚠️ quote mismatch\n")
				}
			} else {
				grossBA := opp.SpreadBAMean
				netBA := opp.NetBA
				countBA := opp.SpreadBACount

				buf.WriteString(fmt.Sprintf("   Gross: +%.3f%% → Net: +%.3f%% (%d/3600 sec)\n",
					grossBA/100, netBA/100, countBA,
				))
				buf.WriteString(fmt.Sprintf("   Depth: %s / %s | %s↔%s\n",
					formatDepth(opp.AvgDepthBUSD),
					formatDepth(opp.AvgDepthAUSD),
					opp.ExchBMarket,
					opp.ExchAMarket,
				))
				if opp.QuoteMismatch {
					buf.WriteString("   ⚠️ quote mismatch\n")
				}
			}
		}
		buf.WriteString("\n")

		// Round-Trip Opportunities Section
		// These are pairs where one direction is strong enough to cover a weak/negative reverse.
		// Filter: RoundTripViable=true but NOT already Bidirectional (those are already shown above)
		var roundTripOpps []ArbOpportunity
		for _, opp := range report.Opportunities {
			if opp.RoundTripViable && !opp.Bidirectional {
				roundTripOpps = append(roundTripOpps, opp)
			}
		}

		if len(roundTripOpps) > 0 {
			// Sort by best round-trip net
			sort.Slice(roundTripOpps, func(i, j int) bool {
				netI := maxFloat64(roundTripOpps[i].RoundTripABNet, roundTripOpps[i].RoundTripBANet)
				netJ := maxFloat64(roundTripOpps[j].RoundTripABNet, roundTripOpps[j].RoundTripBANet)
				return netI > netJ
			})

			buf.WriteString("═══ ROUND-TRIP OPPORTUNITIES ═══\n")
			buf.WriteString("<pre>\n")
			buf.WriteString("Pair     | Route         | RT Net | Fwd   | Rev   | Cnt\n")
			buf.WriteString("---------+---------------+--------+-------+-------+----\n")

			for i := 0; i < len(roundTripOpps) && i < 8; i++ {
				opp := roundTripOpps[i]
				pair := normalizePairForDisplay(opp.NormPair)
				if len(pair) > 8 {
					pair = pair[:8]
				}
				pairPad := strings.Repeat(" ", 8-len(pair))

				// Show the better round-trip direction
				if opp.RoundTripABNet >= opp.RoundTripBANet {
					// AB leads: forward=AB (+), reverse=BA (may be -)
					route := fmt.Sprintf("%s↔%s",
						abbreviateExchange(opp.ExchAName),
						abbreviateExchange(opp.ExchBName),
					)
					if len(route) > 14 {
						route = route[:14]
					}
					routePad := strings.Repeat(" ", 14-len(route))
					buf.WriteString(fmt.Sprintf("%s%s | %s%s | %6s | %5s | %5s | %d\n",
						pair, pairPad,
						route, routePad,
						formatNet(opp.RoundTripABNet),
						formatNet(opp.NetAB),
						formatNet(opp.AvgReverseLegAB-opp.ExchAFee-opp.ExchBFee),
						opp.RoundTripABCount,
					))
				} else {
					// BA leads
					route := fmt.Sprintf("%s↔%s",
						abbreviateExchange(opp.ExchBName),
						abbreviateExchange(opp.ExchAName),
					)
					if len(route) > 14 {
						route = route[:14]
					}
					routePad := strings.Repeat(" ", 14-len(route))
					buf.WriteString(fmt.Sprintf("%s%s | %s%s | %6s | %5s | %5s | %d\n",
						pair, pairPad,
						route, routePad,
						formatNet(opp.RoundTripBANet),
						formatNet(opp.NetBA),
						formatNet(opp.AvgReverseLegBA-opp.ExchAFee-opp.ExchBFee),
						opp.RoundTripBACount,
					))
				}
			}
			buf.WriteString("</pre>\n")
			buf.WriteString("RT Net = net after both legs + 2×fees (values in %)\n")
			buf.WriteString("Fwd = strong leg net, Rev = weak leg net (allowed &lt; 0)\n\n")
		}

		// Warnings Section
		buf.WriteString("═══ WARNINGS ═══\n")
		warnings := collectWarnings(report, validOpps)
		if len(warnings) > 0 {
			for _, w := range warnings {
				buf.WriteString(w)
				buf.WriteString("\n")
			}
		} else {
			buf.WriteString("✓ No warnings\n")
		}
	}

	msg := buf.String()

	// Check message length and truncate if needed
	if len(msg) > 3900 {
		msg = truncateMessage(msg)
	}

	return msg
}

// SendArbReport sends the formatted report to Telegram
func SendArbReport(ctx context.Context, report *HourlyReport, botToken, chatID string, logger *zap.Logger) error {
	msg := FormatHourlyReport(report)
	return sendTelegramMessage(ctx, msg, botToken, chatID)
}

// sendTelegramMessage sends a message to Telegram
func sendTelegramMessage(ctx context.Context, message, botToken, chatID string) error {
	url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", botToken)

	payload := map[string]interface{}{
		"chat_id":                chatID,
		"text":                   message,
		"parse_mode":             "HTML",
		"disable_web_page_preview": true,
	}

	jsonPayload, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(jsonPayload))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send telegram message: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("telegram API returned status %d", resp.StatusCode)
	}

	return nil
}

// formatCount formats large numbers with "k" suffix
func formatCount(n int64) string {
	if n >= 10000 {
		return fmt.Sprintf("%.1fk", float64(n)/1000)
	}
	if n >= 1000 {
		return fmt.Sprintf("%.1fk", float64(n)/1000)
	}
	return fmt.Sprintf("%d", n)
}

// formatLatency formats latency in microseconds as milliseconds
func formatLatency(latencyUs int64) string {
	if latencyUs == 0 {
		return "-"
	}
	ms := float64(latencyUs) / 1000.0
	if ms < 1 {
		return fmt.Sprintf("%.2fms", ms)
	}
	return fmt.Sprintf("%.0fms", ms)
}

// formatNet formats net spread as percentage with +/- sign (input is bps, output is %)
func formatNet(net float64) string {
	pct := net / 100.0
	if pct >= 0 {
		return fmt.Sprintf("+%.3f%%", pct)
	}
	return fmt.Sprintf("%.3f%%", pct)
}

// formatDepth formats depth as $Xk format
func formatDepth(depth float64) string {
	if depth < 1000 {
		return fmt.Sprintf("$%.0f", depth)
	}
	if depth < 1000000 {
		return fmt.Sprintf("$%.1fk", depth/1000)
	}
	return fmt.Sprintf("$%.1fM", depth/1000000)
}

// abbreviateExchange returns short form of exchange name
func abbreviateExchange(name string) string {
	switch name {
	case "Binance":
		return "Bnc"
	case "BitMEX":
		return "BitMEX"
	case "MEXC":
		return "MEXC"
	case "dYdX":
		return "dYdX"
	default:
		if len(name) > 6 {
			return name[:3]
		}
		return name
	}
}

// normalizePairForDisplay normalizes pair string for display
func normalizePairForDisplay(pair string) string {
	// Replace common quote currencies with symbols
	pair = strings.ReplaceAll(pair, "USDT", "$")
	pair = strings.ReplaceAll(pair, "USDC", "$")
	pair = strings.ReplaceAll(pair, "USD", "$")
	return pair
}

// extractAndFormatFees extracts unique exchange fees and formats them
func extractAndFormatFees(opps []ArbOpportunity) string {
	feeMap := make(map[string]float64)

	for _, opp := range opps {
		feeMap[opp.ExchAName] = opp.ExchAFee
		feeMap[opp.ExchBName] = opp.ExchBFee
	}

	// Sort exchanges alphabetically
	var exchanges []string
	for name := range feeMap {
		exchanges = append(exchanges, name)
	}
	sort.Strings(exchanges)

	var fees []string
	for _, name := range exchanges {
		fees = append(fees, fmt.Sprintf("%s=%.3f%%", name, feeMap[name]/100))
	}

	return strings.Join(fees, ", ")
}

// getTopOpportunities returns the top N opportunities by max net spread
func getTopOpportunities(opps []ArbOpportunity, topN int) []ArbOpportunity {
	if len(opps) == 0 {
		return []ArbOpportunity{}
	}

	// Sort by max(NetAB, NetBA) descending
	sort.Slice(opps, func(i, j int) bool {
		maxI := math.Max(opps[i].NetAB, opps[i].NetBA)
		maxJ := math.Max(opps[j].NetAB, opps[j].NetBA)
		return maxI > maxJ
	})

	if len(opps) > topN {
		return opps[:topN]
	}
	return opps
}

// collectWarnings collects all warnings from the report
func collectWarnings(report *HourlyReport, validOpps []ArbOpportunity) []string {
	var warnings []string

	// Gap seconds threshold: only warn if unusually high
	// For hourly reports: >600 sec (>10 min of missing data out of 3600)
	// For daily reports: >14400 sec (>4 hours out of 86400)
	gapThreshold := 600
	if report.ReportType == "Daily" {
		gapThreshold = 14400
	}
	for _, row := range report.Quality {
		if row.GapSeconds > gapThreshold {
			warnings = append(warnings, fmt.Sprintf("⚠️ %s: %d gap seconds (threshold: %d)",
				row.ExchangeName, row.GapSeconds, gapThreshold,
			))
		}
	}

	// Stale-pair warnings intentionally suppressed: they're high-frequency noise
	// (per-exchange pair count) and don't drive any action. Re-enable here if
	// we ever need a stale-pair SLA alert.

	// Check for bidirectional or round-trip opportunities
	hasBidirectional := false
	hasRoundTrip := false
	for _, opp := range validOpps {
		if opp.Bidirectional {
			hasBidirectional = true
		}
		if opp.RoundTripViable {
			hasRoundTrip = true
		}
	}
	if !hasBidirectional && !hasRoundTrip && len(validOpps) > 0 {
		warnings = append(warnings, "⚠️ No bidirectional or round-trip opportunities found")
	}

	// SPOT↔SPOT warning is no longer needed: such pairs are filtered out of
	// validOpps before they reach this point (see FormatHourlyReport).

	return warnings
}

// truncateMessage truncates the message to fit Telegram's 4096 char limit
func truncateMessage(msg string) string {
	// Try to truncate at the details section
	detailsIdx := strings.Index(msg, "═══ TOP DETAILS ═══")
	if detailsIdx > 0 {
		return msg[:detailsIdx] + "... truncated, see DB for full report"
	}

	// Fallback: just truncate and add notice
	if len(msg) > 3900 {
		return msg[:3900] + "\n\n... truncated, see DB for full report"
	}

	return msg
}

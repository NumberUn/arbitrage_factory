package main

import (
	"bytes"
	"context"
	"fmt"
	"html/template"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"
)

// reportData holds all template values for the scout HTML report.
type reportData struct {
	ReportType      string
	PeriodStr       string
	Location        string
	OpportunityCount int
	ExchangeCount   int
	PerpCount       int
	SpotCount       int
	BestNetSpread   string
	BestNetPair     string
	BidirCount      int
	RoundTripCount  int
	Top3HTML        template.HTML
	HourlyNote      string
	OppsTableHTML   template.HTML
	RTTableHTML     template.HTML
	QualTableHTML   template.HTML
	WarningsHTML    template.HTML
	GeneratedAt     string
	LocationFooter  string
	SpreadBarsHTML  template.HTML
	DoughnutHTML    template.HTML
}

var scoutReportTemplate = template.Must(template.New("scout").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Scout Arb Report — {{.ReportType}}</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{background:#0d1117;color:#e6edf3;font-family:'Segoe UI',system-ui,sans-serif;font-size:14px;line-height:1.5}
a{color:#388bfd}
.container{max-width:1200px;margin:0 auto;padding:24px}

/* header */
.header{margin-bottom:24px}
.header-top{display:flex;align-items:baseline;gap:16px;flex-wrap:wrap}
.header-title{font-size:22px;font-weight:700;color:#e6edf3}
.header-period{color:#8b949e;font-size:13px}
.header-big{margin-top:8px;display:flex;align-items:baseline;gap:8px}
.big-number{font-size:48px;font-weight:800;color:#3fb950;letter-spacing:-2px}
.big-label{color:#8b949e;font-size:15px}

/* KPI cards */
.kpi-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:24px}
@media(max-width:800px){.kpi-grid{grid-template-columns:repeat(2,1fr)}}
.kpi-card{background:#161b22;border:1px solid #21262d;border-radius:8px;padding:16px}
.kpi-value{font-size:32px;font-weight:700;color:#e6edf3;line-height:1}
.kpi-label{color:#8b949e;font-size:12px;margin-top:4px}
.kpi-sub{color:#8b949e;font-size:11px;margin-top:2px}

/* section */
.section{margin-bottom:32px}
.section-title{font-size:14px;font-weight:600;color:#8b949e;text-transform:uppercase;letter-spacing:.5px;margin-bottom:12px;padding-bottom:6px;border-bottom:1px solid #21262d}

/* top-3 opp cards */
.top3-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px}
@media(max-width:800px){.top3-grid{grid-template-columns:1fr}}
.opp-card{background:#161b22;border:1px solid #21262d;border-radius:8px;padding:16px}
.opp-rank{font-size:24px;font-weight:800;margin-bottom:4px}
.opp-pair{font-size:16px;font-weight:600;margin-bottom:4px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.opp-dir{color:#8b949e;font-size:12px;margin-bottom:8px}
.opp-stats{display:flex;align-items:center;gap:6px;flex-wrap:wrap;font-size:13px}
.stat-net{color:#3fb950;font-weight:700}
.stat-gross{color:#8b949e}
.stat-freq{color:#388bfd}
.stat-depth{color:#8b949e}
.stat-label{color:#555;font-size:11px}
.stat-sep{color:#30363d}

/* charts */
.charts-grid{display:grid;grid-template-columns:1fr 1fr;gap:24px;margin-bottom:24px}
@media(max-width:800px){.charts-grid{grid-template-columns:1fr}}
.chart-card{background:#161b22;border:1px solid #21262d;border-radius:8px;padding:16px}
.chart-title{font-size:13px;font-weight:600;color:#8b949e;margin-bottom:12px}
.chart-placeholder{color:#8b949e;font-size:13px;padding:24px;text-align:center;background:#0d1117;border-radius:6px;border:1px dashed #21262d}
/* CSS bar chart */
.bar-row{display:flex;align-items:center;gap:8px;margin-bottom:6px;font-size:12px}
.bar-label{width:140px;text-align:right;color:#8b949e;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;flex-shrink:0}
.bar-track{flex:1;height:18px;background:#21262d;border-radius:4px;overflow:hidden}
.bar-fill{height:100%;border-radius:4px;min-width:2px}
.bar-value{width:55px;color:#e6edf3;font-weight:600;font-size:11px;flex-shrink:0}
/* CSS doughnut replacement: stacked horizontal bar */
.stack-bar{display:flex;height:28px;border-radius:6px;overflow:hidden;margin-bottom:10px}
.stack-seg{height:100%;min-width:2px}
.legend-grid{display:flex;flex-wrap:wrap;gap:6px 14px;font-size:12px}
.legend-item{display:flex;align-items:center;gap:4px}
.legend-dot{width:10px;height:10px;border-radius:50%;flex-shrink:0}
.legend-text{color:#8b949e}
.legend-count{color:#e6edf3;font-weight:600}

/* tables */
.data-table{width:100%;border-collapse:collapse;font-size:13px}
.data-table th{text-align:left;padding:8px 10px;background:#161b22;color:#8b949e;font-weight:600;font-size:11px;text-transform:uppercase;letter-spacing:.3px;border-bottom:1px solid #21262d;white-space:nowrap}
.data-table td{padding:7px 10px;border-bottom:1px solid #21262d}
.data-table tbody tr:hover{background:#161b22}
.num-green{color:#3fb950;font-weight:600}
.num-red{color:#f85149;font-weight:600}
.num-muted{color:#8b949e}
.mono{font-family:monospace}
.table-note{color:#8b949e;font-size:11px;margin-top:8px}

/* tags */
.tag{display:inline-block;padding:1px 7px;border-radius:10px;font-size:11px;font-weight:600;color:#e6edf3}
.flag{display:inline-block;padding:1px 6px;border-radius:8px;font-size:11px;font-weight:500}
.flag-bidir{background:#1f6feb;color:#e6edf3}
.flag-warn{background:#3d2010;color:#d29922}

/* health bar */
.health-bar-bg{display:inline-block;width:60px;height:6px;background:#21262d;border-radius:3px;vertical-align:middle;margin-right:6px}
.health-bar-fill{height:6px;border-radius:3px}
.health-pct{font-size:11px;vertical-align:middle}

/* warnings */
.warn-item{padding:8px 12px;border-radius:6px;margin-bottom:6px;font-size:13px}
.warn-yellow{background:#271a0c;border-left:3px solid #d29922;color:#d29922}
.warn-info{background:#0d1f36;border-left:3px solid #388bfd;color:#388bfd}
.warn-ok{background:#0d1f18;border-left:3px solid #3fb950;color:#3fb950}

/* footer */
.footer{margin-top:40px;padding-top:16px;border-top:1px solid #21262d;color:#8b949e;font-size:12px;text-align:center}

.empty-note{color:#8b949e;font-size:13px;padding:16px;text-align:center}
</style>
</head>
<body>
<div class="container">

<!-- HEADER -->
<div class="header">
  <div class="header-top">
    <span class="header-title">🔭 Scout Arb Report — {{.ReportType}}</span>
    <span class="header-period">{{.PeriodStr}} · {{.Location}}</span>
  </div>
  <div class="header-big">
    <span class="big-number">{{.OpportunityCount}}</span>
    <span class="big-label">profitable opportunities</span>
  </div>
</div>

<!-- KPI CARDS -->
<div class="kpi-grid">
  <div class="kpi-card">
    <div class="kpi-value">{{.ExchangeCount}}</div>
    <div class="kpi-label">Exchanges</div>
    <div class="kpi-sub">{{.PerpCount}} PERP · {{.SpotCount}} SPOT</div>
  </div>
  <div class="kpi-card">
    <div class="kpi-value" style="color:#3fb950">{{.BestNetSpread}}</div>
    <div class="kpi-label">Best Net Spread</div>
    <div class="kpi-sub">{{.BestNetPair}}</div>
  </div>
  <div class="kpi-card">
    <div class="kpi-value" style="color:#388bfd">{{.BidirCount}}</div>
    <div class="kpi-label">Bidirectional</div>
    <div class="kpi-sub">net &gt; 0 in both directions</div>
  </div>
  <div class="kpi-card">
    <div class="kpi-value" style="color:#a371f7">{{.RoundTripCount}}</div>
    <div class="kpi-label">Round-Trip Viable</div>
    <div class="kpi-sub">fwd + rev net &gt; 0</div>
  </div>
</div>

<!-- TOP 3 OPPORTUNITIES -->
<div class="section">
  <div class="section-title">Top 3 Opportunities</div>
  <div class="top3-grid">
    {{.Top3HTML}}
  </div>
</div>

<!-- CHARTS -->
<div class="charts-grid">
  <div class="chart-card">
    <div class="chart-title">Net Spread Distribution (top 10)</div>
    {{.SpreadBarsHTML}}
  </div>
  <div class="chart-card">
    <div class="chart-title">Opportunities by Exchange (buy side)</div>
    {{.DoughnutHTML}}
  </div>
</div>

<!-- 24H PLACEHOLDER -->
<div class="section">
  <div class="section-title">Spread Activity Over 24h</div>
  <div class="chart-placeholder">
    {{.HourlyNote}}
  </div>
</div>

<!-- FULL OPPORTUNITIES TABLE -->
<div class="section">
  <div class="section-title">All Opportunities (net &gt; 0)</div>
  {{.OppsTableHTML}}
</div>

<!-- ROUND-TRIP TABLE -->
<div class="section">
  <div class="section-title">Round-Trip Opportunities (viable, not bidirectional)</div>
  {{.RTTableHTML}}
</div>

<!-- DATA QUALITY TABLE -->
<div class="section">
  <div class="section-title">Data Quality</div>
  {{.QualTableHTML}}
</div>

<!-- WARNINGS -->
<div class="section">
  <div class="section-title">Warnings</div>
  {{.WarningsHTML}}
</div>

<!-- FOOTER -->
<div class="footer">
  Arbitrage Factory Scout · Generated {{.GeneratedAt}} UTC · {{.LocationFooter}}
</div>

</div><!-- /container -->
</body>
</html>`))

// GenerateScoutHTMLReport creates a self-contained HTML report for scout data.
func GenerateScoutHTMLReport(report *HourlyReport) string {
	// ── derive values used across sections ──────────────────────────────────

	reportType := report.ReportType
	if reportType == "" {
		reportType = "Hourly"
	}
	location := report.Location
	if location == "" {
		location = "Unknown"
	}

	// Sort opportunities by max(NetABOpen, NetBAOpen) descending (defensive copy).
	// T-095: NetABOpen / NetBAOpen = net spreads computed only over buckets where
	// the spread was positive — true profitability signal when pair is actively
	// in spread, not diluted by inactive periods. Legacy NetAB / NetBA dilute
	// spiky pairs to ~0 in 24h reports. Falls back to legacy when Open = 0
	// (older data points before T-095 deploy).
	opps := make([]ArbOpportunity, len(report.Opportunities))
	copy(opps, report.Opportunities)
	scoreOf := func(o ArbOpportunity) float64 {
		s := math.Max(o.NetABOpen, o.NetBAOpen)
		if s != 0 {
			return s
		}
		return math.Max(o.NetAB, o.NetBA)
	}
	sort.Slice(opps, func(i, j int) bool {
		return scoreOf(opps[i]) > scoreOf(opps[j])
	})

	// Valid opportunities: net > 0 in at least one direction, exclude SPOT↔SPOT.
	// T-095: also accept pairs whose ACTIVE-PERIOD net is positive even if the
	// whole-window mean diluted to ≤0. Minimum-active-seconds guard prevents
	// single-tick noise from polluting the report.
	const minActiveSeconds = 60 // 1 min of active spread for spiky-pair acceptance
	var validOpps []ArbOpportunity
	for _, o := range opps {
		activeAB := o.NetABOpen > 0 && o.SpreadABCount >= minActiveSeconds
		activeBA := o.NetBAOpen > 0 && o.SpreadBACount >= minActiveSeconds
		legacy := o.NetAB > 0 || o.NetBA > 0
		if (activeAB || activeBA || legacy) && !strings.Contains(o.HedgeType, "SPOT↔SPOT") {
			validOpps = append(validOpps, o)
		}
	}

	// KPI: exchange count + PERP/SPOT breakdown
	exchNames := make(map[string]bool)
	perpSet := make(map[string]bool)
	spotSet := make(map[string]bool)
	for _, q := range report.Quality {
		if !exchNames[q.ExchangeName] {
			exchNames[q.ExchangeName] = true
		}
		if strings.ToUpper(q.MarketType) == "PERP" {
			perpSet[q.ExchangeName+"_PERP"] = true
		} else {
			spotSet[q.ExchangeName+"_SPOT"] = true
		}
	}
	for _, o := range validOpps {
		exchNames[o.ExchAName] = true
		exchNames[o.ExchBName] = true
		if strings.Contains(o.ExchAMarket, "PERP") {
			perpSet[o.ExchAName+"_PERP"] = true
		} else {
			spotSet[o.ExchAName+"_SPOT"] = true
		}
		if strings.Contains(o.ExchBMarket, "PERP") {
			perpSet[o.ExchBName+"_PERP"] = true
		} else {
			spotSet[o.ExchBName+"_SPOT"] = true
		}
	}
	exchCount := len(exchNames)
	perpCount := len(perpSet)
	spotCount := len(spotSet)

	// KPI: best net spread
	bestNet := 0.0
	bestNetPair := "-"
	for _, o := range validOpps {
		// T-095: prefer NetABOpen/NetBAOpen for "best net" — same rationale as the sort
		n := math.Max(o.NetABOpen, o.NetBAOpen)
		if n == 0 {
			n = math.Max(o.NetAB, o.NetBA)
		}
		if n > bestNet {
			bestNet = n
			bestNetPair = o.NormPair
		}
	}

	// KPI: bidirectional count
	bidirCount := 0
	for _, o := range validOpps {
		if o.Bidirectional {
			bidirCount++
		}
	}

	// KPI: round-trip viable
	rtCount := 0
	for _, o := range report.Opportunities {
		if o.RoundTripViable {
			rtCount++
		}
	}

	// Period strings
	var periodStr string
	if reportType == "Daily" {
		periodStr = fmt.Sprintf("%s 00:00 — %s 00:00 UTC",
			report.PeriodStart.Format("2006-01-02"),
			report.PeriodEnd.Format("2006-01-02"),
		)
	} else {
		periodStr = fmt.Sprintf("%s — %s UTC · %s",
			report.PeriodStart.Format("15:04"),
			report.PeriodEnd.Format("15:04"),
			report.PeriodStart.Format("2006-01-02"),
		)
	}

	// ── Top 3 opportunities ──────────────────────────────────────────────────
	top3 := validOpps
	if len(top3) > 3 {
		top3 = top3[:3]
	}

	// ── Chart data: top 10 net spread distribution ───────────────────────────
	chartOpps := validOpps
	if len(chartOpps) > 10 {
		chartOpps = chartOpps[:10]
	}

	type chartEntry struct {
		Label string
		Value float64
		Color string
	}
	var spreadEntries []chartEntry
	for _, o := range chartOpps {
		net := math.Max(o.NetAB, o.NetBA)
		// "SOL BingX→Tbt" style label
		base := normalizePairForDisplay(o.NormPair)
		var label string
		if o.NetAB >= o.NetBA {
			label = fmt.Sprintf("%s %s→%s", base, abbreviateExchange(o.ExchAName), abbreviateExchange(o.ExchBName))
		} else {
			label = fmt.Sprintf("%s %s→%s", base, abbreviateExchange(o.ExchBName), abbreviateExchange(o.ExchAName))
		}
		color := "#3fb950"
		if net < 5 {
			color = "#d29922"
		}
		spreadEntries = append(spreadEntries, chartEntry{label, net / 100.0, color})
	}

	// ── Exchange doughnut: buy-side exchange counts ──────────────────────────
	buySideCount := make(map[string]int)
	for _, o := range validOpps {
		if o.NetAB >= o.NetBA {
			// Buying on B (lower ask), so B is the buy side
			buySideCount[o.ExchBName]++
		} else {
			buySideCount[o.ExchAName]++
		}
	}
	type doughnutEntry struct {
		Label string
		Value int
	}
	var doughnutEntries []doughnutEntry
	for k, v := range buySideCount {
		doughnutEntries = append(doughnutEntries, doughnutEntry{k, v})
	}
	sort.Slice(doughnutEntries, func(i, j int) bool {
		return doughnutEntries[i].Value > doughnutEntries[j].Value
	})

	// ── Round-trip opps ──────────────────────────────────────────────────────
	var rtOpps []ArbOpportunity
	for _, o := range report.Opportunities {
		if o.RoundTripViable && !o.Bidirectional {
			rtOpps = append(rtOpps, o)
		}
	}
	sort.Slice(rtOpps, func(i, j int) bool {
		return math.Max(rtOpps[i].RoundTripABNet, rtOpps[i].RoundTripBANet) >
			math.Max(rtOpps[j].RoundTripABNet, rtOpps[j].RoundTripBANet)
	})

	// ── Warnings ─────────────────────────────────────────────────────────────
	var warnings []string
	for _, q := range report.Quality {
		if q.GapSeconds > 0 {
			warnings = append(warnings, fmt.Sprintf("⚠ %s: %d gap seconds", q.ExchangeName, q.GapSeconds))
		}
	}
	// Stale pairs shown in quality table only — not as individual warnings
	// (too noisy: low-volume pairs update every 5-10s, always look "stale")
	quoteMismatchCount := 0
	for _, o := range validOpps {
		if o.QuoteMismatch {
			quoteMismatchCount++
		}
	}
	if quoteMismatchCount > 0 {
		warnings = append(warnings, fmt.Sprintf("ℹ %d SPOT↔PERP pairs: quote mismatch", quoteMismatchCount))
	}
	if len(validOpps) > 0 && bidirCount == 0 {
		warnings = append(warnings, "⚠ No bidirectional opportunities found")
	}

	// ── Render HTML ──────────────────────────────────────────────────────────
	var b strings.Builder

	// ── Top-3 cards HTML ─────────────────────────────────────────────────────
	var top3HTML strings.Builder
	rankColors := []string{"#d29922", "#888", "#a371f7"}
	for i, o := range top3 {
		// T-095: prefer active-period nets — see All Opportunities loop comment.
		var net, gross float64
		var dir string
		var freq int
		preferAB := o.NetABOpen >= o.NetBAOpen
		if o.NetABOpen == 0 && o.NetBAOpen == 0 {
			preferAB = o.NetAB >= o.NetBA
		}
		if preferAB {
			net = o.NetABOpen
			if net == 0 {
				net = o.NetAB
			}
			gross = o.SpreadABMeanOpen
			if gross == 0 {
				gross = o.SpreadABMean
			}
			dir = fmt.Sprintf("%s → %s", o.ExchAName, o.ExchBName)
			freq = o.SpreadABCount
		} else {
			net = o.NetBAOpen
			if net == 0 {
				net = o.NetBA
			}
			gross = o.SpreadBAMeanOpen
			if gross == 0 {
				gross = o.SpreadBAMean
			}
			dir = fmt.Sprintf("%s → %s", o.ExchBName, o.ExchAName)
			freq = o.SpreadBACount
		}
		depth := math.Min(o.AvgDepthAUSD, o.AvgDepthBUSD)
		htTag, htColor := htmlHedgeTag(o.HedgeType)
		rankColor := "#3fb950"
		if i < len(rankColors) {
			rankColor = rankColors[i]
		}
		top3HTML.WriteString(fmt.Sprintf(`
		<div class="opp-card">
			<div class="opp-rank" style="color:%s">#%d</div>
			<div class="opp-pair">%s <span class="tag" style="background:%s">%s</span></div>
			<div class="opp-dir">%s</div>
			<div class="opp-stats">
				<span class="stat-net">+%.3f%%</span>
				<span class="stat-label">net</span>
				<span class="stat-sep">·</span>
				<span class="stat-gross">%.3f%%</span>
				<span class="stat-label">gross</span>
				<span class="stat-sep">·</span>
				<span class="stat-freq">%d sec/hr</span>
				<span class="stat-sep">·</span>
				<span class="stat-depth">%s</span>
			</div>
		</div>`,
			rankColor, i+1,
			htmlEscape(o.NormPair), htColor, htTag,
			htmlEscape(dir),
			net/100.0,
			gross/100.0,
			freq,
			formatDepth(depth),
		))
	}
	if len(top3) == 0 {
		top3HTML.WriteString(`<div class="empty-note">No profitable opportunities in this period.</div>`)
	}

	// ── Full opps table HTML ──────────────────────────────────────────────────
	var oppsTableHTML strings.Builder
	oppsTableHTML.WriteString(`
	<table class="data-table">
		<thead><tr>
			<th>Pair</th><th>Direction</th><th>Net %</th><th>Gross %</th>
			<th>Freq (sec/hr)</th><th>Depth</th><th>Type</th><th>Flags</th>
		</tr></thead><tbody>`)
	for _, o := range validOpps {
		// T-095: pick the better direction by NetABOpen/NetBAOpen — true active-period
		// net. For display, show NET (from active-period when available, fallback to
		// whole-window) and GROSS = corresponding mean (active-period when available).
		var net, gross float64
		var dir string
		var freq int
		// Decide direction: prefer active-period nets when populated
		preferAB := o.NetABOpen >= o.NetBAOpen
		if o.NetABOpen == 0 && o.NetBAOpen == 0 {
			preferAB = o.NetAB >= o.NetBA
		}
		if preferAB {
			net = o.NetABOpen
			if net == 0 {
				net = o.NetAB
			}
			gross = o.SpreadABMeanOpen
			if gross == 0 {
				gross = o.SpreadABMean
			}
			dir = fmt.Sprintf("%s → %s", o.ExchAName, o.ExchBName)
			freq = o.SpreadABCount
		} else {
			net = o.NetBAOpen
			if net == 0 {
				net = o.NetBA
			}
			gross = o.SpreadBAMeanOpen
			if gross == 0 {
				gross = o.SpreadBAMean
			}
			dir = fmt.Sprintf("%s → %s", o.ExchBName, o.ExchAName)
			freq = o.SpreadBACount
		}
		htTag, htColor := htmlHedgeTag(o.HedgeType)
		var flags []string
		if o.Bidirectional {
			flags = append(flags, `<span class="flag flag-bidir">↔ bidir</span>`)
		}
		if o.QuoteMismatch {
			flags = append(flags, `<span class="flag flag-warn">⚠ quote</span>`)
		}
		if o.MinDepthUSD < 1000 {
			flags = append(flags, `<span class="flag flag-warn">⚠ depth</span>`)
		}
		oppsTableHTML.WriteString(fmt.Sprintf(`
		<tr>
			<td class="mono">%s</td>
			<td>%s</td>
			<td class="num-green">+%.3f%%</td>
			<td class="num-muted">%.3f%%</td>
			<td class="num-muted">%d</td>
			<td class="num-muted">%s</td>
			<td><span class="tag" style="background:%s">%s</span></td>
			<td>%s</td>
		</tr>`,
			htmlEscape(o.NormPair),
			htmlEscape(dir),
			net/100.0,
			gross/100.0,
			freq,
			formatDepth(math.Min(o.AvgDepthAUSD, o.AvgDepthBUSD)),
			htColor, htTag,
			strings.Join(flags, " "),
		))
	}
	if len(validOpps) == 0 {
		oppsTableHTML.WriteString(`<tr><td colspan="8" style="text-align:center;color:#666">No opportunities with net &gt; 0</td></tr>`)
	}
	oppsTableHTML.WriteString(`</tbody></table>`)

	// ── Round-trip table HTML ─────────────────────────────────────────────────
	var rtTableHTML strings.Builder
	if len(rtOpps) > 0 {
		rtTableHTML.WriteString(`
	<table class="data-table">
		<thead><tr>
			<th>Pair</th><th>Route</th><th>RT Net %</th><th>Fwd %</th><th>Rev %</th><th>Count</th>
		</tr></thead><tbody>`)
		for _, o := range rtOpps {
			var rtNet, fwd, rev float64
			var route string
			var cnt int
			if o.RoundTripABNet >= o.RoundTripBANet {
				rtNet = o.RoundTripABNet
				fwd = o.NetAB
				rev = o.AvgReverseLegAB - o.ExchAFee - o.ExchBFee
				route = fmt.Sprintf("%s ↔ %s", abbreviateExchange(o.ExchAName), abbreviateExchange(o.ExchBName))
				cnt = o.RoundTripABCount
			} else {
				rtNet = o.RoundTripBANet
				fwd = o.NetBA
				rev = o.AvgReverseLegBA - o.ExchAFee - o.ExchBFee
				route = fmt.Sprintf("%s ↔ %s", abbreviateExchange(o.ExchBName), abbreviateExchange(o.ExchAName))
				cnt = o.RoundTripBACount
			}
			revClass := "num-green"
			if rev < 0 {
				revClass = "num-red"
			}
			rtTableHTML.WriteString(fmt.Sprintf(`
		<tr>
			<td class="mono">%s</td>
			<td>%s</td>
			<td class="num-green">+%.3f%%</td>
			<td class="num-green">+%.3f%%</td>
			<td class="%s">%.3f%%</td>
			<td class="num-muted">%d</td>
		</tr>`,
				htmlEscape(o.NormPair),
				htmlEscape(route),
				rtNet/100.0,
				fwd/100.0,
				revClass, rev/100.0,
				cnt,
			))
		}
		rtTableHTML.WriteString(`</tbody></table>
	<p class="table-note">RT Net = net after both legs + 2×fees. Fwd = strong leg net. Rev = weak leg net (may be negative).</p>`)
	} else {
		rtTableHTML.WriteString(`<div class="empty-note">No round-trip only opportunities (all viable ones are already bidirectional).</div>`)
	}

	// ── Data quality table HTML ───────────────────────────────────────────────
	var qualTableHTML strings.Builder
	qualTableHTML.WriteString(`
	<table class="data-table">
		<thead><tr>
			<th>Exchange</th><th>Type</th><th>Snaps</th><th>Gaps</th>
			<th>Stale</th><th>Latency</th><th>Health</th>
		</tr></thead><tbody>`)
	for _, q := range report.Quality {
		health := htmlHealthScore(q)
		healthColor := "#3fb950"
		if health < 70 {
			healthColor = "#f85149"
		} else if health < 95 {
			healthColor = "#d29922"
		}
		qualTableHTML.WriteString(fmt.Sprintf(`
		<tr>
			<td>%s</td>
			<td><span class="tag" style="background:#21262d;border:1px solid #30363d">%s</span></td>
			<td class="num-muted">%s</td>
			<td class="num-muted">%d</td>
			<td class="num-muted">%d</td>
			<td class="num-muted">%s</td>
			<td>
				<div class="health-bar-bg">
					<div class="health-bar-fill" style="width:%.0f%%;background:%s"></div>
				</div>
				<span class="health-pct" style="color:%s">%.0f%%</span>
			</td>
		</tr>`,
			htmlEscape(q.ExchangeName),
			htmlEscape(q.MarketType),
			formatCount(q.Snapshots),
			q.GapSeconds,
			q.StalePairs,
			formatLatency(q.LatencyP50Us),
			health, healthColor,
			healthColor, health,
		))
	}
	if len(report.Quality) == 0 {
		qualTableHTML.WriteString(`<tr><td colspan="7" style="text-align:center;color:#666">No data quality rows</td></tr>`)
	}
	qualTableHTML.WriteString(`</tbody></table>`)

	// ── Warnings HTML ────────────────────────────────────────────────────────
	var warningsHTML strings.Builder
	if len(warnings) == 0 {
		warningsHTML.WriteString(`<div class="warn-item warn-ok">✓ No warnings</div>`)
	} else {
		for _, w := range warnings {
			class := "warn-item warn-yellow"
			if strings.HasPrefix(w, "ℹ") {
				class = "warn-item warn-info"
			}
			warningsHTML.WriteString(fmt.Sprintf(`<div class="%s">%s</div>`, class, htmlEscape(w)))
		}
	}

	// ── Spread bar chart HTML (CSS-only, no JS) ────────────────────────────
	var spreadBarsHTML strings.Builder
	if len(spreadEntries) > 0 {
		maxVal := spreadEntries[0].Value // already sorted descending
		for _, e := range spreadEntries {
			pct := 0.0
			if maxVal > 0 {
				pct = (e.Value / maxVal) * 100
			}
			spreadBarsHTML.WriteString(fmt.Sprintf(
				`<div class="bar-row"><span class="bar-label">%s</span>`+
					`<div class="bar-track"><div class="bar-fill" style="width:%.1f%%;background:%s"></div></div>`+
					`<span class="bar-value">%.3f%%</span></div>`,
				htmlEscape(e.Label), pct, e.Color, e.Value,
			))
		}
	} else {
		spreadBarsHTML.WriteString(`<div class="empty-note">No data</div>`)
	}

	// ── Exchange doughnut replacement: stacked bar + legend (CSS-only) ──────
	doughColors := []string{
		"#388bfd", "#3fb950", "#a371f7", "#d29922", "#f85149",
		"#79c0ff", "#56d364", "#d2a8ff", "#e3b341", "#ff7b72",
	}
	var doughnutHTML strings.Builder
	if len(doughnutEntries) > 0 {
		total := 0
		for _, e := range doughnutEntries {
			total += e.Value
		}
		// Stacked bar
		doughnutHTML.WriteString(`<div class="stack-bar">`)
		for i, e := range doughnutEntries {
			pct := float64(e.Value) / float64(total) * 100
			color := doughColors[i%len(doughColors)]
			doughnutHTML.WriteString(fmt.Sprintf(
				`<div class="stack-seg" style="width:%.1f%%;background:%s" title="%s: %d"></div>`,
				pct, color, htmlEscape(e.Label), e.Value,
			))
		}
		doughnutHTML.WriteString(`</div>`)
		// Legend
		doughnutHTML.WriteString(`<div class="legend-grid">`)
		for i, e := range doughnutEntries {
			color := doughColors[i%len(doughColors)]
			pct := float64(e.Value) / float64(total) * 100
			doughnutHTML.WriteString(fmt.Sprintf(
				`<span class="legend-item"><span class="legend-dot" style="background:%s"></span>`+
					`<span class="legend-text">%s</span> <span class="legend-count">%d (%.0f%%)</span></span>`,
				color, htmlEscape(e.Label), e.Value, pct,
			))
		}
		doughnutHTML.WriteString(`</div>`)
	} else {
		doughnutHTML.WriteString(`<div class="empty-note">No data</div>`)
	}

	// ── Generate the complete HTML ────────────────────────────────────────────
	bestNetFormatted := fmt.Sprintf("+%.3f%%", bestNet/100.0)
	placeholder24h := "Hourly breakdown available in daily report."
	if reportType == "Daily" {
		placeholder24h = "Hourly breakdown not available in this report structure."
	}
	generatedAt := time.Now().UTC().Format("2006-01-02 15:04")

	data := reportData{
		ReportType:       reportType,
		PeriodStr:        periodStr,
		Location:         location,
		OpportunityCount: len(validOpps),
		ExchangeCount:    exchCount,
		PerpCount:        perpCount,
		SpotCount:        spotCount,
		BestNetSpread:    bestNetFormatted,
		BestNetPair:      bestNetPair,
		BidirCount:       bidirCount,
		RoundTripCount:   rtCount,
		Top3HTML:         template.HTML(top3HTML.String()),
		HourlyNote:       placeholder24h,
		OppsTableHTML:    template.HTML(oppsTableHTML.String()),
		RTTableHTML:      template.HTML(rtTableHTML.String()),
		QualTableHTML:    template.HTML(qualTableHTML.String()),
		WarningsHTML:     template.HTML(warningsHTML.String()),
		GeneratedAt:      generatedAt,
		LocationFooter:   location,
		SpreadBarsHTML:   template.HTML(spreadBarsHTML.String()),
		DoughnutHTML:     template.HTML(doughnutHTML.String()),
	}

	if err := scoutReportTemplate.Execute(&b, data); err != nil {
		return fmt.Sprintf("<html><body><h1>Template error</h1><pre>%s</pre></body></html>", err.Error())
	}

	return b.String()
}

// SendScoutHTMLReport generates and sends the HTML report as a Telegram document.
func SendScoutHTMLReport(ctx context.Context, report *HourlyReport, botToken, chatID string, logger *zap.Logger) error {
	html := GenerateScoutHTMLReport(report)

	reportType := report.ReportType
	if reportType == "" {
		reportType = "Hourly"
	}
	filename := fmt.Sprintf("scout_arb_%s_%s.html",
		strings.ToLower(reportType),
		report.PeriodStart.UTC().Format("20060102_1504"),
	)

	caption := fmt.Sprintf("🔭 Scout Arb Report — %s · %s · %d opportunities",
		reportType,
		report.Location,
		func() int {
			n := 0
			for _, o := range report.Opportunities {
				if o.NetAB > 0 || o.NetBA > 0 {
					n++
				}
			}
			return n
		}(),
	)

	return sendTelegramDocument(ctx, botToken, chatID, filename, caption, []byte(html))
}

// sendTelegramDocument sends a file as a Telegram document via multipart form POST.
func sendTelegramDocument(ctx context.Context, botToken, chatID, filename, caption string, data []byte) error {
	apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendDocument", botToken)

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)

	// chat_id field
	if err := mw.WriteField("chat_id", chatID); err != nil {
		return fmt.Errorf("write chat_id field: %w", err)
	}

	// caption field
	if caption != "" {
		if err := mw.WriteField("caption", caption); err != nil {
			return fmt.Errorf("write caption field: %w", err)
		}
	}

	// document file part
	part, err := mw.CreateFormFile("document", filename)
	if err != nil {
		return fmt.Errorf("create form file: %w", err)
	}
	if _, err := io.Copy(part, bytes.NewReader(data)); err != nil {
		return fmt.Errorf("copy document data: %w", err)
	}

	if err := mw.Close(); err != nil {
		return fmt.Errorf("close multipart writer: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, &body)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())

	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("send document to telegram: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("telegram sendDocument returned %d: %s", resp.StatusCode, string(respBody))
	}

	return nil
}

// htmlHealthScore computes a 0–100 health score for a DataQualityRow.
// Deductions: gap coverage, stale pairs, high latency.
func htmlHealthScore(q DataQualityRow) float64 {
	score := 100.0
	score -= float64(q.GapSeconds) / 36.0 // 3600 gap seconds = -100
	score -= float64(q.StalePairs) * 5.0
	if q.LatencyP50Us > 100_000 { // > 100ms
		score -= 10.0
	}
	if score < 0 {
		score = 0
	}
	if score > 100 {
		score = 100
	}
	return score
}

// htmlHedgeTag returns the display tag text and background colour for a HedgeType string.
func htmlHedgeTag(hedgeType string) (string, string) {
	switch {
	case strings.Contains(hedgeType, "PERP↔PERP"):
		return "P↔P", "#1f6feb"
	case strings.Contains(hedgeType, "SPOT↔PERP"):
		return "S↔P", "#6e40c9"
	default:
		return "S↔S", "#b91c1c"
	}
}

// htmlEscape escapes the five HTML special characters.
func htmlEscape(s string) string {
	s = strings.ReplaceAll(s, "&", "&amp;")
	s = strings.ReplaceAll(s, "<", "&lt;")
	s = strings.ReplaceAll(s, ">", "&gt;")
	s = strings.ReplaceAll(s, `"`, "&#34;")
	s = strings.ReplaceAll(s, "'", "&#39;")
	return s
}

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
	"time"
)

// =============================================================================
// Report data structures
// =============================================================================

// DailyReport holds all data needed to generate an HTML report.
type DailyReport struct {
	ReportType  string // "Daily" or "Hourly"
	Server      string // e.g. "Tokyo"
	PeriodStart time.Time
	PeriodEnd   time.Time

	// KPIs
	TotalTrades     int
	HedgedTrades    int
	SingleLegTrades int
	WinRate         float64 // 0-100
	AvgProfitBps    float64
	TotalPnLUSD     float64
	NetExposureUSD  float64

	// Hourly PnL buckets
	HourlyPnL []HourlyPnLBucket

	// Trades by exchange pair
	ExchangePairStats []ExchPairStat

	// Spread opportunities (from strategy detections)
	SpreadOpps []SpreadOpp

	// Hourly spread frequency (for chart)
	HourlySpreadFreq []HourlySpreadBucket

	// Data quality per exchange
	ExchangeHealth []ExchangeHealthRow

	// Position snapshots
	Positions []PositionSnapshot

	// Balancer status
	BalancerActive   bool
	BalancerInterval time.Duration
	RebalanceCount   int
	CircuitBreakers  []CircuitBreakerStatus
}

// HourlyPnLBucket holds cumulative PnL for a given hour.
type HourlyPnLBucket struct {
	Hour      int // 0-23
	CumPnLUSD float64
}

// ExchPairStat holds trade stats for a specific exchange pair direction.
type ExchPairStat struct {
	BuyExch   string
	SellExch  string
	Hedged    int
	SingleLeg int
	AvgPnLBps float64
}

// SpreadOpp describes a detected spread opportunity.
type SpreadOpp struct {
	Pair      string
	Direction string  // e.g. "BingX → Toobit"
	MedianBps float64 // internal bps value (divide by 100 for display)
	FreqPerHr float64
	DepthUSD  float64
	Status    string // "Active", "Low depth", "Below threshold"
}

// HourlySpreadBucket holds spread detection count per hour per pair.
type HourlySpreadBucket struct {
	Hour  int
	Pair  string
	Count int
}

// ExchangeHealthRow holds data quality metrics per exchange.
type ExchangeHealthRow struct {
	Exchange     string
	Snapshots    int64
	InversionPct float64
	GapsOver1m   int
	LatencyP50Ms float64
	HealthPct    float64 // 0-100
}

// PositionSnapshot holds position state per trading pair.
type PositionSnapshot struct {
	Pair        string
	Positions   map[string]float64 // exchange → signed position
	NetExposure float64
	UnrealPnL   float64
	IsHedged    bool
}

// CircuitBreakerStatus holds circuit breaker state per exchange.
type CircuitBreakerStatus struct {
	Exchange  string
	IsTripped bool
	Until     time.Time
}

// =============================================================================
// HTML report generation
// =============================================================================

// GenerateHTMLReport creates a self-contained HTML report string from the report data.
func GenerateHTMLReport(report *DailyReport) string {
	// Marshal chart data as JSON for embedding in JS
	hourlyPnLJSON, _ := json.Marshal(report.HourlyPnL)
	exchPairsJSON, _ := json.Marshal(report.ExchangePairStats)
	spreadFreqJSON, _ := json.Marshal(report.HourlySpreadFreq)

	// Format period strings
	periodStr := fmt.Sprintf("%s – %s",
		report.PeriodStart.UTC().Format("2006-01-02 15:04"),
		report.PeriodEnd.UTC().Format("2006-01-02 15:04"),
	)
	generatedAt := time.Now().UTC().Format("2006-01-02 15:04:05 UTC")

	// PnL color class
	pnlClass := "positive"
	if report.TotalPnLUSD < 0 {
		pnlClass = "negative"
	}
	pnlSign := "+"
	if report.TotalPnLUSD < 0 {
		pnlSign = ""
	}

	// Net exposure color
	exposureClass := "neutral"
	if report.NetExposureUSD > 500 || report.NetExposureUSD < -500 {
		exposureClass = "negative"
	} else if report.NetExposureUSD == 0 {
		exposureClass = "positive"
	}

	// Build spread opps table rows
	var spreadRows strings.Builder
	for _, opp := range report.SpreadOpps {
		statusClass := "tag-active"
		switch opp.Status {
		case "Low depth":
			statusClass = "tag-warn"
		case "Below threshold":
			statusClass = "tag-inactive"
		}
		spreadRows.WriteString(fmt.Sprintf(`
            <tr>
                <td>%s</td>
                <td>%s</td>
                <td class="num">%.3f%%</td>
                <td class="num">%.1f/hr</td>
                <td class="num">$%.0f</td>
                <td><span class="tag %s">%s</span></td>
            </tr>`,
			opp.Pair, opp.Direction,
			opp.MedianBps/100.0,
			opp.FreqPerHr,
			opp.DepthUSD,
			statusClass, opp.Status,
		))
	}

	// Build exchange health table rows
	var healthRows strings.Builder
	for _, h := range report.ExchangeHealth {
		healthClass := "health-green"
		if h.HealthPct < 70 {
			healthClass = "health-red"
		} else if h.HealthPct < 90 {
			healthClass = "health-yellow"
		}
		invClass := ""
		if h.InversionPct > 1 {
			invClass = "negative"
		}
		healthRows.WriteString(fmt.Sprintf(`
            <tr>
                <td>%s</td>
                <td class="num">%d</td>
                <td class="num %s">%.2f%%</td>
                <td class="num">%d</td>
                <td class="num">%.0fms</td>
                <td>
                    <div class="health-bar-wrap">
                        <div class="health-bar %s" style="width:%.0f%%"></div>
                        <span class="health-label">%.0f%%</span>
                    </div>
                </td>
            </tr>`,
			h.Exchange,
			h.Snapshots,
			invClass, h.InversionPct,
			h.GapsOver1m,
			h.LatencyP50Ms,
			healthClass, h.HealthPct,
			h.HealthPct,
		))
	}

	// Build position cards
	var posCards strings.Builder
	for _, pos := range report.Positions {
		hedgeLabel := `<span class="tag tag-active">Hedged</span>`
		if !pos.IsHedged {
			hedgeLabel = `<span class="tag tag-warn">Unhedged</span>`
		}
		pnlCls := "positive"
		if pos.UnrealPnL < 0 {
			pnlCls = "negative"
		}
		pnlSgn := "+"
		if pos.UnrealPnL < 0 {
			pnlSgn = ""
		}

		var posLines strings.Builder
		for exch, size := range pos.Positions {
			sizeClass := "positive"
			if size < 0 {
				sizeClass = "negative"
			}
			posLines.WriteString(fmt.Sprintf(`
                    <div class="pos-line">
                        <span class="pos-exch">%s</span>
                        <span class="pos-size %s">%+.4f</span>
                    </div>`, exch, sizeClass, size))
		}

		posCards.WriteString(fmt.Sprintf(`
            <div class="pos-card">
                <div class="pos-header">
                    <span class="pos-pair">%s</span>
                    %s
                </div>
                <div class="pos-body">%s</div>
                <div class="pos-footer">
                    <div class="pos-stat">
                        <span class="stat-label">Net Exposure</span>
                        <span class="stat-value">$%.2f</span>
                    </div>
                    <div class="pos-stat">
                        <span class="stat-label">Unreal. P&amp;L</span>
                        <span class="stat-value %s">%s%.2f</span>
                    </div>
                </div>
            </div>`,
			pos.Pair, hedgeLabel,
			posLines.String(),
			pos.NetExposure,
			pnlCls, pnlSgn, pos.UnrealPnL,
		))
	}

	// Build circuit breaker status line
	var cbParts []string
	for _, cb := range report.CircuitBreakers {
		if cb.IsTripped {
			cbParts = append(cbParts, fmt.Sprintf(
				`<span class="tag tag-inactive">%s tripped until %s</span>`,
				cb.Exchange, cb.Until.UTC().Format("15:04 UTC"),
			))
		} else {
			cbParts = append(cbParts, fmt.Sprintf(
				`<span class="tag tag-active">%s OK</span>`, cb.Exchange,
			))
		}
	}
	cbHTML := strings.Join(cbParts, " ")
	if cbHTML == "" {
		cbHTML = `<span class="muted">No circuit breakers configured</span>`
	}

	balancerStatus := "Inactive"
	balancerClass := "muted"
	if report.BalancerActive {
		balancerStatus = fmt.Sprintf("Active · interval %s · %d rebalances",
			report.BalancerInterval.Round(time.Second), report.RebalanceCount)
		balancerClass = "positive"
	}

	html := fmt.Sprintf(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>%s Arb Report – %s</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  :root {
    --bg:       #0d1117;
    --card:     #161b22;
    --border:   #21262d;
    --text:     #e6edf3;
    --muted:    #8b949e;
    --green:    #3fb950;
    --red:      #f85149;
    --yellow:   #d29922;
    --blue:     #388bfd;
    --font:     -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
  }
  body { background: var(--bg); color: var(--text); font-family: var(--font); font-size: 14px; line-height: 1.5; }
  a { color: var(--blue); }

  /* Layout */
  .container { max-width: 1200px; margin: 0 auto; padding: 24px 16px; }
  .section { margin-bottom: 32px; }
  .section-title { font-size: 12px; font-weight: 600; text-transform: uppercase; letter-spacing: .08em; color: var(--muted); margin-bottom: 12px; border-bottom: 1px solid var(--border); padding-bottom: 6px; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 16px; }
  .grid-4 { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; }
  .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }

  /* Header */
  .header { margin-bottom: 28px; }
  .header-top { display: flex; align-items: baseline; gap: 16px; flex-wrap: wrap; margin-bottom: 4px; }
  .report-title { font-size: 22px; font-weight: 700; }
  .report-meta { color: var(--muted); font-size: 13px; }
  .pnl-big { font-size: 36px; font-weight: 700; margin-top: 8px; }

  /* KPI cards */
  .kpi-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: .07em; color: var(--muted); margin-bottom: 6px; }
  .kpi-value { font-size: 26px; font-weight: 700; line-height: 1.1; }
  .kpi-sub { font-size: 12px; color: var(--muted); margin-top: 4px; }

  /* Colors */
  .positive { color: var(--green); }
  .negative { color: var(--red); }
  .neutral  { color: var(--yellow); }
  .muted    { color: var(--muted); }

  /* Charts */
  .chart-wrap { position: relative; height: 240px; }

  /* Tables */
  table { width: 100%%; border-collapse: collapse; font-size: 13px; }
  th { text-align: left; font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: .06em; color: var(--muted); padding: 6px 10px; border-bottom: 1px solid var(--border); }
  td { padding: 8px 10px; border-bottom: 1px solid var(--border); }
  tr:last-child td { border-bottom: none; }
  tr:hover td { background: rgba(255,255,255,.02); }
  .num { text-align: right; font-variant-numeric: tabular-nums; }

  /* Tags */
  .tag { display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 600; }
  .tag-active   { background: rgba(63,185,80,.15); color: var(--green); }
  .tag-warn     { background: rgba(210,153,34,.15); color: var(--yellow); }
  .tag-inactive { background: rgba(248,81,73,.15);  color: var(--red); }

  /* Health bar */
  .health-bar-wrap { display: flex; align-items: center; gap: 8px; }
  .health-bar { height: 6px; border-radius: 3px; min-width: 4px; }
  .health-green  { background: var(--green); }
  .health-yellow { background: var(--yellow); }
  .health-red    { background: var(--red); }
  .health-label { font-size: 12px; color: var(--muted); white-space: nowrap; }

  /* Position cards */
  .pos-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(280px, 1fr)); gap: 12px; }
  .pos-card { background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 14px; }
  .pos-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; }
  .pos-pair { font-weight: 700; font-size: 15px; }
  .pos-body { margin-bottom: 10px; }
  .pos-line { display: flex; justify-content: space-between; padding: 3px 0; font-size: 13px; }
  .pos-exch { color: var(--muted); }
  .pos-size { font-variant-numeric: tabular-nums; font-weight: 600; }
  .pos-footer { display: flex; justify-content: space-between; border-top: 1px solid var(--border); padding-top: 8px; }
  .pos-stat { display: flex; flex-direction: column; }
  .stat-label { font-size: 10px; text-transform: uppercase; letter-spacing: .06em; color: var(--muted); }
  .stat-value { font-weight: 600; font-size: 14px; font-variant-numeric: tabular-nums; }

  /* Balancer / CB row */
  .status-row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin-top: 8px; }

  /* Footer */
  .footer { border-top: 1px solid var(--border); padding-top: 16px; color: var(--muted); font-size: 12px; text-align: center; }
</style>
</head>
<body>
<div class="container">

  <!-- ===== HEADER ===== -->
  <div class="header">
    <div class="header-top">
      <span class="report-title">📊 %s Arb Report</span>
      <span class="report-meta">%s · %s</span>
    </div>
    <div class="pnl-big %s">%s$%.2f</div>
  </div>

  <!-- ===== KPI CARDS ===== -->
  <div class="section">
    <div class="section-title">Key Performance Indicators</div>
    <div class="grid-4">
      <div class="card">
        <div class="kpi-label">Total Trades</div>
        <div class="kpi-value">%d</div>
        <div class="kpi-sub">%d hedged · %d single-leg</div>
      </div>
      <div class="card">
        <div class="kpi-label">Win Rate</div>
        <div class="kpi-value">%.1f%%</div>
        <div class="kpi-sub">&nbsp;</div>
      </div>
      <div class="card">
        <div class="kpi-label">Avg Profit / Trade</div>
        <div class="kpi-value">%.3f%%</div>
        <div class="kpi-sub">%.1f bps gross</div>
      </div>
      <div class="card">
        <div class="kpi-label">Net Exposure</div>
        <div class="kpi-value %s">$%.0f</div>
        <div class="kpi-sub">%d hedged positions</div>
      </div>
    </div>
  </div>

  <!-- ===== PNL & TRADES ===== -->
  <div class="section">
    <div class="section-title">P&amp;L &amp; Trades</div>
    <div class="grid-2">
      <div class="card">
        <div style="font-size:12px;color:var(--muted);margin-bottom:8px;">Cumulative P&amp;L (hourly)</div>
        <div class="chart-wrap"><canvas id="pnlChart"></canvas></div>
      </div>
      <div class="card">
        <div style="font-size:12px;color:var(--muted);margin-bottom:8px;">Trades by Exchange Pair</div>
        <div class="chart-wrap"><canvas id="pairChart"></canvas></div>
      </div>
    </div>
  </div>

  <!-- ===== SPREADS & OPPORTUNITIES ===== -->
  <div class="section">
    <div class="section-title">Spreads &amp; Opportunities</div>
    <div class="card" style="margin-bottom:12px;">
      <div style="font-size:12px;color:var(--muted);margin-bottom:8px;">Spread Detections per Hour (top 5 pairs)</div>
      <div class="chart-wrap"><canvas id="spreadChart"></canvas></div>
    </div>
    <div class="card">
      <table>
        <thead>
          <tr>
            <th>Pair</th>
            <th>Direction</th>
            <th class="num">Median Spread</th>
            <th class="num">Frequency</th>
            <th class="num">Depth</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>%s</tbody>
      </table>
    </div>
  </div>

  <!-- ===== DATA QUALITY ===== -->
  <div class="section">
    <div class="section-title">Data Quality</div>
    <div class="card">
      <table>
        <thead>
          <tr>
            <th>Exchange</th>
            <th class="num">Snapshots</th>
            <th class="num">Inversion %%</th>
            <th class="num">Gaps &gt;1m</th>
            <th class="num">P50 Latency</th>
            <th>Health</th>
          </tr>
        </thead>
        <tbody>%s</tbody>
      </table>
    </div>
  </div>

  <!-- ===== POSITIONS & RISK ===== -->
  <div class="section">
    <div class="section-title">Positions &amp; Risk</div>
    <div class="pos-grid">%s</div>
    <div class="card" style="margin-top:12px;">
      <div style="font-size:12px;color:var(--muted);margin-bottom:6px;">Balancer</div>
      <span class="%s">%s</span>
      <div class="status-row">
        <span style="font-size:12px;color:var(--muted);">Circuit Breakers:</span>
        %s
      </div>
    </div>
  </div>

  <!-- ===== FOOTER ===== -->
  <div class="footer">
    Arbitrage Factory · Generated %s · %s
  </div>

</div><!-- /container -->

<script>
const reportData = {
    hourlyPnl: %s,
    exchPairs: %s,
    spreadFreq: %s
};

// ── Cumulative PnL Chart ──────────────────────────────────────────────────────
(function() {
    const buckets = reportData.hourlyPnl;
    if (!buckets || buckets.length === 0) return;
    const labels = buckets.map(b => String(b.Hour).padStart(2,'0') + ':00');
    const data   = buckets.map(b => b.CumPnLUSD);
    const positiveColor = '#3fb950';
    const negativeColor = '#f85149';
    const lastVal = data[data.length - 1] || 0;
    const lineColor = lastVal >= 0 ? positiveColor : negativeColor;
    new Chart(document.getElementById('pnlChart'), {
        type: 'line',
        data: {
            labels,
            datasets: [{
                data,
                borderColor: lineColor,
                backgroundColor: lineColor + '18',
                borderWidth: 2,
                pointRadius: 2,
                fill: true,
                tension: 0.3
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: { legend: { display: false } },
            scales: {
                x: { ticks: { color: '#8b949e', maxTicksLimit: 8 }, grid: { color: '#21262d' } },
                y: { ticks: { color: '#8b949e', callback: v => '$' + v.toFixed(0) }, grid: { color: '#21262d' } }
            }
        }
    });
})();

// ── Trades by Exchange Pair ───────────────────────────────────────────────────
(function() {
    const pairs = reportData.exchPairs;
    if (!pairs || pairs.length === 0) return;
    const labels  = pairs.map(p => p.BuyExch + ' → ' + p.SellExch);
    const hedged  = pairs.map(p => p.Hedged);
    const single  = pairs.map(p => p.SingleLeg);
    new Chart(document.getElementById('pairChart'), {
        type: 'bar',
        data: {
            labels,
            datasets: [
                { label: 'Hedged',     data: hedged, backgroundColor: '#3fb950aa', borderRadius: 3 },
                { label: 'Single-leg', data: single, backgroundColor: '#f85149aa', borderRadius: 3 }
            ]
        },
        options: {
            indexAxis: 'y',
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: { color: '#8b949e', boxWidth: 12, padding: 12 }
                }
            },
            scales: {
                x: { stacked: true, ticks: { color: '#8b949e' }, grid: { color: '#21262d' } },
                y: { stacked: true, ticks: { color: '#8b949e' }, grid: { display: false } }
            }
        }
    });
})();

// ── Spread Frequency Chart ────────────────────────────────────────────────────
(function() {
    const freq = reportData.spreadFreq;
    if (!freq || freq.length === 0) return;

    // Collect unique pairs and hours
    const pairSet = {};
    const hourSet = {};
    freq.forEach(b => { pairSet[b.Pair] = true; hourSet[b.Hour] = true; });
    const pairs = Object.keys(pairSet).slice(0, 5);
    const hours = Object.keys(hourSet).map(Number).sort((a, b) => a - b);
    const labels = hours.map(h => String(h).padStart(2,'0') + ':00');

    const palette = ['#388bfd', '#3fb950', '#d29922', '#f85149', '#a371f7'];
    const datasets = pairs.map((pair, i) => {
        const dataMap = {};
        freq.filter(b => b.Pair === pair).forEach(b => { dataMap[b.Hour] = b.Count; });
        return {
            label: pair,
            data: hours.map(h => dataMap[h] || 0),
            borderColor: palette[i %% palette.length],
            backgroundColor: palette[i %% palette.length] + '22',
            borderWidth: 2,
            fill: true,
            tension: 0.3,
            pointRadius: 2
        };
    });

    new Chart(document.getElementById('spreadChart'), {
        type: 'line',
        data: { labels, datasets },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { labels: { color: '#8b949e', boxWidth: 12, padding: 10 } }
            },
            scales: {
                x: { ticks: { color: '#8b949e', maxTicksLimit: 8 }, grid: { color: '#21262d' } },
                y: { ticks: { color: '#8b949e' }, grid: { color: '#21262d' } }
            }
        }
    });
})();
</script>
</body>
</html>`,
		// <title>
		report.ReportType, report.Server,
		// Header
		report.ReportType,
		report.Server,
		periodStr,
		pnlClass, pnlSign, report.TotalPnLUSD,
		// KPI cards
		report.TotalTrades,
		report.HedgedTrades, report.SingleLegTrades,
		report.WinRate,
		report.AvgProfitBps/100.0,
		report.AvgProfitBps,
		exposureClass, report.NetExposureUSD,
		report.HedgedTrades,
		// Spread table
		spreadRows.String(),
		// Health table
		healthRows.String(),
		// Position cards
		posCards.String(),
		// Balancer
		balancerClass, balancerStatus,
		cbHTML,
		// Footer
		generatedAt, report.Server,
		// JS data
		string(hourlyPnLJSON),
		string(exchPairsJSON),
		string(spreadFreqJSON),
	)

	return html
}

// =============================================================================
// Telegram document sender
// =============================================================================

// SendTelegramDocument sends an HTML file as a document to Telegram via the Bot API.
// botToken is the full bot token (e.g. "123456:ABC-xyz"), chatID is the target chat.
func SendTelegramDocument(botToken, chatID, filename string, content []byte) error {
	apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendDocument", botToken)

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)

	// chat_id field
	if err := mw.WriteField("chat_id", chatID); err != nil {
		return fmt.Errorf("write chat_id field: %w", err)
	}

	// caption field
	caption := fmt.Sprintf("📊 Arbitrage Factory Report · %s", time.Now().UTC().Format("2006-01-02 15:04 UTC"))
	if err := mw.WriteField("caption", caption); err != nil {
		return fmt.Errorf("write caption field: %w", err)
	}

	// document field — file upload
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="document"; filename="%s"`, filename))
	h.Set("Content-Type", "text/html; charset=utf-8")
	part, err := mw.CreatePart(h)
	if err != nil {
		return fmt.Errorf("create document part: %w", err)
	}
	if _, err := io.Copy(part, bytes.NewReader(content)); err != nil {
		return fmt.Errorf("write document content: %w", err)
	}

	if err := mw.Close(); err != nil {
		return fmt.Errorf("close multipart writer: %w", err)
	}

	client := &http.Client{Timeout: 30 * time.Second}
	req, err := http.NewRequest(http.MethodPost, apiURL, &body)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("telegram API returned %d: %s", resp.StatusCode, string(respBody))
	}

	return nil
}

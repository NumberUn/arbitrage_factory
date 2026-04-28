"""
Funding-rate edge analyzer (T-073, research).

Reads funding_rates_historical, computes:
  - Per (exchange, symbol) annualized stats: mean, median, std, p10/p90/p99 APR.
  - For every (long_exch, short_exch, symbol) where both legs exist, hourly-aligned
    spread series, mean/std/percentiles, %time>50bps, %time>200bps, net APR after fees.
  - Renders an HTML report with top combos, time-series, and per-exchange histograms.

Sign convention (DOUBLE-CHECKED with the example in the task spec):
  A long position with funding_rate>0 PAYS funding → collects -funding_rate.
  A short position with funding_rate>0 RECEIVES funding → collects +funding_rate.
  Net per-period collected by [long A, short B] = (-funding_A) + funding_B.

  Worked example from task spec:
    Binance funding_A = +0.01% per 8h, Bybit funding_B = -0.01% per 8h.
    [long Binance, short Bybit] = -0.01% + (-0.01%) = -0.02% per 8h → BAD.   ✓
    [long Bybit,   short Binance] = -(-0.01%) + 0.01% = +0.02% per 8h → GOOD. ✓
  Convention verified.

Annualization (per task spec):
    annualized_rate = period_rate * (24 / interval_hours) * 365

Fee-drag model (per task spec, 30-day hold assumption):
    4 taker fees × 5 bps = 20 bps round-trip absolute cost.
    Amortized over 30 days: 20 bps / 30 × 365 = 243.33 bps APR.
    net_apr = mean_spread_apr - 0.024333

Run:
    python3 analyze.py [--out output/funding_edge_analysis_<YYYY-MM-DD>.html]
"""

from __future__ import annotations

import argparse
import base64
import io
import logging
import os
from datetime import datetime, timezone
from typing import Optional

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psycopg2
import psycopg2.extras

from universe import T073_SYMBOLS, T076_NEW_SYMBOLS

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("funding_analyze")

FEE_PER_LEG_BPS = 5.0          # taker fee, one side
LEGS_ROUND_TRIP = 4            # 2 entries + 2 exits across 2 venues
HOLD_DAYS = 30
FEE_DRAG_APR = (FEE_PER_LEG_BPS * LEGS_ROUND_TRIP / 1e4) * (365 / HOLD_DAYS)
# == 0.024333... == 243 bps APR

EDGE_THRESHOLD_NET_APR = 0.15  # 15% net APR threshold for YES verdict
MIN_SAMPLE_DAYS = 30           # minimum overlapping days for a combo to count


def get_db_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if url:
        return url
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    user = os.environ.get("POSTGRES_USER", "postgres")
    pw   = os.environ.get("POSTGRES_PASSWORD", "")
    db   = os.environ.get("POSTGRES_DB", "postgres")
    return f"postgres://{user}:{pw}@{host}:{port}/{db}"


# ---------------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------------

def load(conn) -> pd.DataFrame:
    """Pull all rows. Small enough to fit in memory (8 exch × 3 sym × 90d × 24h ≤ 51840)."""
    df = pd.read_sql(
        "SELECT exchange, symbol, funding_ts, rate, interval_hours "
        "FROM funding_rates_historical ORDER BY funding_ts",
        conn,
    )
    df["rate"] = df["rate"].astype(float)
    df["funding_ts"] = pd.to_datetime(df["funding_ts"], utc=True)
    return df


# ---------------------------------------------------------------------------
# Per-exchange stats
# ---------------------------------------------------------------------------

def per_exchange_stats(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for (exch, sym), g in df.groupby(["exchange", "symbol"]):
        if g.empty:
            continue
        interval = int(g["interval_hours"].mode().iloc[0])
        annualized = g["rate"] * (24 / interval) * 365
        rows.append({
            "exchange": exch, "symbol": sym, "interval_hours": interval,
            "n_periods": len(g),
            "mean_apr": annualized.mean(),
            "median_apr": annualized.median(),
            "std_apr": annualized.std(),
            "p10_apr": annualized.quantile(0.10),
            "p90_apr": annualized.quantile(0.90),
            "p99_apr": annualized.quantile(0.99),
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Pairwise spread analysis
# ---------------------------------------------------------------------------

def _hourly_apr_series(g: pd.DataFrame) -> pd.Series:
    """Forward-fill per-period funding rates onto a 1-hour grid, expressed as APR."""
    if g.empty:
        return pd.Series(dtype=float)
    interval = int(g["interval_hours"].mode().iloc[0])
    apr = g.set_index("funding_ts")["rate"] * (24 / interval) * 365
    apr = apr.sort_index()
    # Resample to 1H, forward-fill within the funding window
    full_idx = pd.date_range(apr.index.min().floor("h"), apr.index.max().ceil("h"), freq="1h", tz="UTC")
    return apr.reindex(full_idx, method="ffill")


def pairwise_stats(df: pd.DataFrame) -> pd.DataFrame:
    """
    For every ordered (long_exch, short_exch, symbol), build the hourly spread series
    apr_collected = -apr_long + apr_short, and compute summary stats.
    """
    rows = []
    exchanges = sorted(df["exchange"].unique())
    symbols = sorted(df["symbol"].unique())
    for sym in symbols:
        sym_df = df[df["symbol"] == sym]
        # Pre-build per-exchange hourly APR series for this symbol
        series = {}
        for ex in exchanges:
            g = sym_df[sym_df["exchange"] == ex]
            if g.empty:
                continue
            series[ex] = _hourly_apr_series(g)
        for long_ex in series:
            for short_ex in series:
                if long_ex == short_ex:
                    continue
                a, b = series[long_ex], series[short_ex]
                joined = pd.concat([a, b], axis=1, join="inner").dropna()
                if joined.empty:
                    continue
                joined.columns = ["apr_long", "apr_short"]
                spread = -joined["apr_long"] + joined["apr_short"]
                if len(spread) < 24:
                    continue
                rows.append({
                    "long_exchange": long_ex, "short_exchange": short_ex, "symbol": sym,
                    "n_hours": len(spread),
                    "mean_spread_apr": spread.mean(),
                    "std_spread_apr": spread.std(),
                    "p10_apr": spread.quantile(0.10),
                    "p50_apr": spread.quantile(0.50),
                    "p90_apr": spread.quantile(0.90),
                    "pct_above_50bps": (spread > 0.005).mean(),
                    "pct_above_200bps": (spread > 0.020).mean(),
                    "net_apr_after_fees": spread.mean() - FEE_DRAG_APR,
                })
    return pd.DataFrame(rows).sort_values("net_apr_after_fees", ascending=False)


# ---------------------------------------------------------------------------
# Plot helpers — return base64 PNG strings
# ---------------------------------------------------------------------------

def _png_b64(fig) -> str:
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=110, bbox_inches="tight")
    plt.close(fig)
    return base64.b64encode(buf.getvalue()).decode()


def plot_top_spreads(df: pd.DataFrame, top: pd.DataFrame, n: int = 3) -> str:
    if top.empty:
        return ""
    fig, ax = plt.subplots(figsize=(11, 4.5))
    for _, row in top.head(n).iterrows():
        sym_df = df[df["symbol"] == row["symbol"]]
        a = _hourly_apr_series(sym_df[sym_df["exchange"] == row["long_exchange"]])
        b = _hourly_apr_series(sym_df[sym_df["exchange"] == row["short_exchange"]])
        joined = pd.concat([a, b], axis=1, join="inner").dropna()
        joined.columns = ["apr_long", "apr_short"]
        spread = -joined["apr_long"] + joined["apr_short"]
        label = f"long {row['long_exchange']} / short {row['short_exchange']} ({row['symbol']})"
        ax.plot(spread.index, spread * 100, label=label, linewidth=0.9)
    ax.axhline(FEE_DRAG_APR * 100, color="red", linestyle="--", linewidth=0.8,
               label=f"fee drag ({FEE_DRAG_APR*100:.1f}% APR)")
    ax.set_ylabel("Spread APR (%)")
    ax.set_xlabel("UTC")
    ax.set_title(f"Top {n} funding spreads — hourly forward-filled")
    ax.legend(loc="best", fontsize=8)
    ax.grid(True, alpha=0.3)
    return _png_b64(fig)


def plot_per_exchange_hist(df: pd.DataFrame) -> str:
    exchanges = sorted(df["exchange"].unique())
    if not exchanges:
        return ""
    n = len(exchanges)
    cols = 4
    rows = (n + cols - 1) // cols
    fig, axes = plt.subplots(rows, cols, figsize=(13, 3 * rows), squeeze=False)
    for i, ex in enumerate(exchanges):
        ax = axes[i // cols][i % cols]
        g = df[df["exchange"] == ex]
        interval = int(g["interval_hours"].mode().iloc[0]) if not g.empty else 8
        apr = g["rate"] * (24 / interval) * 365 * 100
        ax.hist(apr, bins=60, color="steelblue", alpha=0.85)
        ax.set_title(f"{ex} (interval {interval}h, n={len(g)})", fontsize=9)
        ax.set_xlabel("APR (%)", fontsize=8)
        ax.tick_params(labelsize=7)
        ax.grid(True, alpha=0.3)
    # blank unused
    for j in range(n, rows * cols):
        axes[j // cols][j % cols].axis("off")
    fig.tight_layout()
    return _png_b64(fig)


# ---------------------------------------------------------------------------
# HTML
# ---------------------------------------------------------------------------

HTML_TMPL = """<!doctype html>
<html><head><meta charset="utf-8"><title>Funding edge — {date}</title>
<style>
  body {{ font-family: -apple-system, sans-serif; margin: 24px; color:#222; max-width: 1200px; }}
  h1 {{ font-size: 22px; }} h2 {{ font-size: 17px; margin-top: 28px; }}
  table {{ border-collapse: collapse; font-size: 13px; }}
  th, td {{ border: 1px solid #ccc; padding: 4px 8px; text-align: right; }}
  th {{ background: #eee; }}
  td.l {{ text-align: left; }}
  .verdict {{ padding: 10px; border-left: 4px solid #888; background: #f7f7f7; margin: 12px 0; }}
  .yes {{ border-left-color: #2c7; }} .no {{ border-left-color: #c33; }}
  .inc {{ border-left-color: #f80; }}
  pre {{ background: #f7f7f7; padding: 10px; font-size: 12px; }}
  img {{ max-width: 100%; }}
</style></head>
<body>
<h1>Funding-rate edge analysis</h1>
<p><b>Run:</b> {run_ts} UTC &nbsp; <b>Symbols:</b> {symbols} &nbsp;
   <b>Window:</b> {start} → {end} ({days} days)</p>
<p><b>Exchanges included:</b> {included}<br>
   <b>Skipped / sparse:</b> {skipped}</p>
<p><b>Fee-drag model:</b> {legs} legs × {fee} bps = {rt} bps round-trip,
   amortized over {hold} days = <b>{drag:.0f} bps APR</b></p>

<div class="verdict {verdict_class}"><b>Verdict:</b> {verdict_text}</div>

<h2>Top combos by net APR after fees (all symbols)</h2>
{top_table}

<h2>Small/Mid-Cap Top Combos (excludes BTC/ETH/SOL)</h2>
{smallcap_table}

<h2>Per-canonical-symbol exchange coverage</h2>
{coverage_table}

<h2>Spread time-series — top 3 combos</h2>
{spread_chart}

<h2>Per-exchange raw funding distribution</h2>
{hist_chart}

<h2>Per-exchange annualized stats</h2>
{exch_table}

<h2>Caveats</h2>
<ul>
  <li><b>Regime change:</b> 90-day window may not generalize. Funding regimes
      can flip with market sentiment (bull vs bear), exchange listings, and
      retail-vs-institutional flow.</li>
  <li><b>Fees are a guess:</b> 5 bps × 4 = 20 bps absolute is a placeholder.
      Real taker fees vary by exchange and tier (Binance VIP0 4 bps, OKX 5 bps,
      Bybit 5.5 bps, dYdX 5 bps maker / 5 bps taker, Hyperliquid 3.5 bps, etc.).
      Maker-only execution would reduce drag substantially.</li>
  <li><b>Capital lockup:</b> Need ~2× notional in collateral (one venue per leg).
      Cost of capital, stablecoin yield foregone, and inter-exchange transfer
      latency all eat into edge.</li>
  <li><b>Liquidation risk:</b> Delta-neutral on paper, but mark-to-market
      divergence between venues can liquidate one leg in volatile moves.
      Conservative leverage (≤3×) recommended.</li>
  <li><b>Counterparty risk:</b> Smaller venues (Toobit, BingX, Hyperliquid)
      carry meaningful exchange-failure risk.</li>
  <li><b>Hold-duration assumption:</b> 30 days is conservative for fee
      amortization; shorter holds inflate fee drag, longer holds reduce it.</li>
  <li><b>Sample-size:</b> any combo with <30 days of overlap is flagged as
      INCONCLUSIVE rather than a positive recommendation.</li>
  <li><b>Net APR is a backward-looking mean.</b> Live execution will see
      slippage, partial fills, and basis risk between perp prices on the two
      venues — none of which are modeled here.</li>
</ul>

</body></html>
"""


def render_html(df: pd.DataFrame, exch_stats: pd.DataFrame, pair_stats: pd.DataFrame,
                included: list[str], skipped: dict[str, str]) -> str:
    run_ts = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    symbols = sorted(df["symbol"].unique().tolist()) if not df.empty else []
    if not df.empty:
        start = df["funding_ts"].min().strftime("%Y-%m-%d")
        end = df["funding_ts"].max().strftime("%Y-%m-%d")
        days = (df["funding_ts"].max() - df["funding_ts"].min()).days
    else:
        start = end = "—"; days = 0

    # Top combos table (all symbols)
    cols = [
        "long_exchange", "short_exchange", "symbol",
        "mean_spread_apr", "std_spread_apr",
        "p10_apr", "p50_apr", "p90_apr",
        "pct_above_50bps", "pct_above_200bps",
        "net_apr_after_fees", "sample_days",
    ]
    rename_map = {
        "mean_spread_apr": "mean APR",
        "std_spread_apr": "std APR",
        "p10_apr": "p10",
        "p50_apr": "p50",
        "p90_apr": "p90",
        "pct_above_50bps": "%>50bps",
        "pct_above_200bps": "%>200bps",
        "net_apr_after_fees": "NET APR",
        "sample_days": "days",
    }

    def _render_top(df_in: pd.DataFrame, n: int) -> str:
        if df_in.empty:
            return "<p><em>No overlapping pairs found.</em></p>"
        t = df_in.head(n).copy()
        t["sample_days"] = t["n_hours"] / 24.0
        return t[cols].rename(columns=rename_map).to_html(
            index=False, float_format=lambda x: f"{x:.4f}",
            classes="t", border=0,
        )

    top_html = _render_top(pair_stats, 10)

    # Small/Mid-Cap section: filter pair_stats to T-076 added symbols only.
    smallcap_stats = pair_stats[pair_stats["symbol"].isin(T076_NEW_SYMBOLS)] \
        if not pair_stats.empty else pair_stats
    smallcap_html = _render_top(smallcap_stats, 20)

    # Per-canonical-symbol coverage table.
    if df.empty:
        coverage_html = "<p><em>No data.</em></p>"
    else:
        all_exchanges = sorted(df["exchange"].unique())
        cov_rows = []
        for sym in sorted(df["symbol"].unique()):
            present = set(df[df["symbol"] == sym]["exchange"].unique())
            row = {"symbol": sym, "n_exch": len(present)}
            for ex in all_exchanges:
                row[ex] = "Y" if ex in present else "-"
            cov_rows.append(row)
        coverage_html = pd.DataFrame(cov_rows).to_html(
            index=False, border=0, classes="t",
        )

    exch_html = exch_stats.to_html(index=False, float_format=lambda x: f"{x:.4f}",
                                   border=0) if not exch_stats.empty else "<p>No data.</p>"

    spread_b64 = plot_top_spreads(df, pair_stats, n=3) if not pair_stats.empty else ""
    spread_chart = (f"<img src='data:image/png;base64,{spread_b64}'>"
                    if spread_b64 else "<p><em>No spread data.</em></p>")
    hist_b64 = plot_per_exchange_hist(df) if not df.empty else ""
    hist_chart = (f"<img src='data:image/png;base64,{hist_b64}'>"
                  if hist_b64 else "<p><em>No data.</em></p>")

    # Verdict
    if pair_stats.empty:
        verdict_class, verdict_text = "inc", "INCONCLUSIVE — no overlapping data."
    else:
        good = pair_stats[
            (pair_stats["net_apr_after_fees"] >= EDGE_THRESHOLD_NET_APR) &
            (pair_stats["n_hours"] >= MIN_SAMPLE_DAYS * 24)
        ]
        if not good.empty:
            best = good.iloc[0]
            verdict_class = "yes"
            verdict_text = (f"YES — at least one combo clears 15% net APR "
                            f"with ≥{MIN_SAMPLE_DAYS}-day sample. Best: "
                            f"long {best['long_exchange']} / short {best['short_exchange']} "
                            f"({best['symbol']}) → net APR "
                            f"{best['net_apr_after_fees']*100:.1f}% on "
                            f"{best['n_hours']/24:.0f} days.")
        else:
            best = pair_stats.iloc[0]
            verdict_class = "no"
            verdict_text = (f"NO — no combo clears 15% net APR with ≥{MIN_SAMPLE_DAYS}-day "
                            f"sample. Best observed: long {best['long_exchange']} / "
                            f"short {best['short_exchange']} ({best['symbol']}) → "
                            f"net APR {best['net_apr_after_fees']*100:.1f}% on "
                            f"{best['n_hours']/24:.0f} days.")

    skipped_str = ", ".join(f"{k} ({v})" for k, v in skipped.items()) if skipped else "(none)"
    return HTML_TMPL.format(
        date=datetime.now().strftime("%Y-%m-%d"),
        run_ts=run_ts,
        symbols=", ".join(symbols),
        start=start, end=end, days=days,
        included=", ".join(included),
        skipped=skipped_str,
        legs=LEGS_ROUND_TRIP, fee=FEE_PER_LEG_BPS,
        rt=int(LEGS_ROUND_TRIP * FEE_PER_LEG_BPS),
        hold=HOLD_DAYS, drag=FEE_DRAG_APR * 1e4,
        verdict_class=verdict_class, verdict_text=verdict_text,
        top_table=top_html, smallcap_table=smallcap_html,
        coverage_table=coverage_html,
        exch_table=exch_html,
        spread_chart=spread_chart, hist_chart=hist_chart,
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def detect_skipped(df: pd.DataFrame, expected: list[str]) -> dict[str, str]:
    skipped = {}
    for ex in expected:
        rows = (df["exchange"] == ex).sum() if not df.empty else 0
        if rows == 0:
            skipped[ex] = "no rows"
        elif rows < 50:
            skipped[ex] = f"sparse ({rows} rows)"
    return skipped


def main():
    ap = argparse.ArgumentParser()
    default_out = os.path.join(
        os.path.dirname(__file__), "output",
        f"funding_edge_analysis_{datetime.now().strftime('%Y-%m-%d')}.html",
    )
    ap.add_argument("--out", default=default_out)
    args = ap.parse_args()

    os.makedirs(os.path.dirname(args.out), exist_ok=True)

    log.info("Connecting to DB...")
    conn = psycopg2.connect(get_db_url())
    try:
        df = load(conn)
    finally:
        conn.close()
    log.info(f"Loaded {len(df)} rows, {df['exchange'].nunique()} exchanges, "
             f"{df['symbol'].nunique()} symbols")

    expected = ["binance", "bitmex", "dydx", "okx", "bybit",
                "hyperliquid", "toobit", "bingx"]
    skipped = detect_skipped(df, expected)
    included = sorted(set(df["exchange"].unique()) - set(skipped.keys())) if not df.empty else []

    log.info("Per-exchange stats...")
    exch_stats = per_exchange_stats(df)

    log.info("Pairwise spread analysis...")
    pair_stats = pairwise_stats(df)
    log.info(f"  {len(pair_stats)} combos analyzed")

    log.info(f"Rendering HTML → {args.out}")
    html = render_html(df, exch_stats, pair_stats, included, skipped)
    with open(args.out, "w") as f:
        f.write(html)
    log.info("Done.")

    # Print top-3 to stdout for quick CLI review
    if not pair_stats.empty:
        log.info("Top 3 combos by net APR after fees:")
        for _, r in pair_stats.head(3).iterrows():
            log.info(f"  long {r['long_exchange']:>11s} / short {r['short_exchange']:<11s} "
                     f"{r['symbol']:>4s}  net_apr={r['net_apr_after_fees']*100:6.2f}%  "
                     f"days={r['n_hours']/24:5.1f}")


if __name__ == "__main__":
    main()

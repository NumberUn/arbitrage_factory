"""
T-087/T-089 — 90-day historical APR comparison: 5 funding-arb topology scenarios.

Compares five candidate topologies for the ETH funding-arb on a common 90-day
window so the user can pick between simplicity and yield:

  A  3-leg with BTC hedge on dYdX        (long ETH dYdX | short ETHUSD BitMEX | short BTC dYdX)
  B  3-leg with BTC hedge on BitMEX-lin  (long ETH dYdX | short ETHUSD BitMEX | short XBTUSDT BitMEX)
  C  2-leg unhedged (current MVP)        (long ETH dYdX | short ETHUSD BitMEX)              + BTC drift
  D  2-leg linear ETHUSDT, no BTC at all (long ETH dYdX | short ETHUSDT BitMEX)
  E  3-leg with BTC hedge on BitMEX-inv  (long ETH dYdX | short ETHUSD BitMEX | short XBTUSD  BitMEX)  T-089

Sign convention (preserved from T-073/T-086):
    long_apr_collected  = -funding_rate_annualized
    short_apr_collected = +funding_rate_annualized
    annualized = rate * (24 / interval_h) * 365

Per-scenario per-hour combined APR is the capital-weighted sum across legs:
    combined_apr_per_h = sum(leg_apr * leg_notional) / total_capital_deployed

For Scenario C the un-hedged BTC margin (~$50) drifts with BTC/USD; we add the
realized drift to "funding-only" APR to show realized return.

Capital deployed (USDC/USDT-equivalent):
    A, B, C: $150     (3 × $50 legs / 2 legs + $50 BTC margin)
    D:       $100

Fee drag (taker, 30-day amortization, per CLAUDE.md §spec):
    2-leg: 4 fees × 5 bps / 30 days × 365 = 243 bps APR
    3-leg: 6 fees × 5 bps / 30 days × 365 = 365 bps APR

Reads:  funding_rates_historical table (populated by fetch.py per T-076 + T-086)
        BTC USD daily close from BitMEX /api/v1/trade/bucketed (for Scenario C drift)

Writes: analyzer/funding_research/output/three_scenario_apr_<YYYY-MM-DD>.html

API reference (BitMEX, verified 2026-04-29 by curl):
    GET https://www.bitmex.com/api/v1/trade/bucketed?binSize=1d&symbol=XBTUSD&count=120&reverse=true
    Response: list of {"timestamp"(iso),"symbol","open","high","low","close","volume", ...}
    No auth required. Used to reconstruct $50 BTC collateral drift over the 90-day window.

Run:
    python3 three_scenario_apr.py                  # real DB
    python3 three_scenario_apr.py --synthetic      # smoke test, no DB / no network

Operator note (T-089) — to populate B/D linear data on production:
    docker exec arb-analyzer python3 /app/funding_research/fetch.py \
        --exchange bitmex --symbol BTC_USDT --days 90
    docker exec arb-analyzer python3 /app/funding_research/fetch.py \
        --exchange bitmex --symbol ETH_USDT --days 90
After both fetches succeed, re-run this script. Scenarios B and D will then
report real numbers instead of "skipped".
"""

from __future__ import annotations

import argparse
import base64
import io
import logging
import os
from datetime import datetime, timedelta, timezone

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("three_scenario_apr")


# ---- Capital + fee model ---------------------------------------------------
LEG_NOTIONAL = 50.0
CAPITAL_3LEG = 150.0
CAPITAL_2LEG_UNHEDGED = 150.0   # $100 stable + $50 BTC margin (Scenario C)
CAPITAL_2LEG_LINEAR = 100.0     # Scenario D — no BTC margin
FEE_PER_LEG_BPS = 5.0
HOLD_DAYS = 30
FEE_DRAG_2LEG_APR = (FEE_PER_LEG_BPS * 4 / 1e4) * (365 / HOLD_DAYS)   # 0.0243
FEE_DRAG_3LEG_APR = (FEE_PER_LEG_BPS * 6 / 1e4) * (365 / HOLD_DAYS)   # 0.0365

BTC_STRESS_DROP = 0.30   # one-time 30% BTC price drop applied to $50 collateral


# ---------------------------------------------------------------------------
# DB
# ---------------------------------------------------------------------------

def get_db_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if url:
        return url
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    user = os.environ.get("POSTGRES_USER", "postgres")
    pw = os.environ.get("POSTGRES_PASSWORD", "")
    db = os.environ.get("POSTGRES_DB", "postgres")
    return f"postgres://{user}:{pw}@{host}:{port}/{db}"


def load_from_db() -> pd.DataFrame:
    import psycopg2
    conn = psycopg2.connect(get_db_url())
    try:
        df = pd.read_sql(
            "SELECT exchange, symbol, funding_ts, rate, interval_hours "
            "FROM funding_rates_historical "
            "WHERE (exchange = 'dydx'   AND symbol IN ('ETH', 'BTC')) "
            "   OR (exchange = 'bitmex' AND symbol IN ('ETH', 'BTC', 'ETH_USDT', 'BTC_USDT')) "
            "ORDER BY funding_ts",
            conn,
        )
    finally:
        conn.close()
    df["rate"] = df["rate"].astype(float)
    df["funding_ts"] = pd.to_datetime(df["funding_ts"], utc=True)
    return df


def load_btc_daily_price(start: datetime, end: datetime) -> pd.Series:
    """Fetch BTC USD daily close from BitMEX /api/v1/trade/bucketed.

    Returns a UTC-indexed daily Series of close prices over [start, end].
    """
    import requests
    days = max(1, (end - start).days + 5)
    url = "https://www.bitmex.com/api/v1/trade/bucketed"
    r = requests.get(url, params={
        "binSize": "1d", "symbol": "XBTUSD", "count": min(days, 200), "reverse": "true",
    }, timeout=30)
    r.raise_for_status()
    data = r.json()
    rows = []
    for it in data:
        ts = pd.to_datetime(it["timestamp"], utc=True)
        rows.append((ts, float(it["close"])))
    s = pd.Series(dict(rows)).sort_index()
    s.index = pd.to_datetime(s.index, utc=True)
    return s


# ---------------------------------------------------------------------------
# Series helpers
# ---------------------------------------------------------------------------

def hourly_apr_series(df: pd.DataFrame, exchange: str, symbol: str) -> pd.Series:
    """Forward-fill the (exchange, symbol) per-period funding rate onto a 1h grid as APR."""
    g = df[(df["exchange"] == exchange) & (df["symbol"] == symbol)]
    if g.empty:
        return pd.Series(dtype=float)
    interval = int(g["interval_hours"].mode().iloc[0])
    apr = g.set_index("funding_ts")["rate"].sort_index() * (24 / interval) * 365
    full_idx = pd.date_range(apr.index.min().floor("h"), apr.index.max().ceil("h"),
                             freq="1h", tz="UTC")
    return apr.reindex(full_idx, method="ffill")


# ---------------------------------------------------------------------------
# Per-scenario combined APR
# ---------------------------------------------------------------------------

def compute_scenario(legs: list[tuple[pd.Series, int, float]],
                     capital: float) -> pd.Series:
    """legs: list of (apr_series, sign, notional). sign = -1 long, +1 short.

    Returns a 1h-indexed Series of combined APR (capital-weighted) on the
    inner-join of the leg series.
    """
    nonempty = [(s, sign, notl) for s, sign, notl in legs if not s.empty]
    if len(nonempty) != len(legs):
        return pd.Series(dtype=float)
    df = pd.concat([s.rename(i) for i, (s, _, _) in enumerate(nonempty)],
                   axis=1, join="inner").dropna()
    if df.empty:
        return pd.Series(dtype=float)
    weighted = sum(df[i] * sign * notl for i, (_, sign, notl) in enumerate(nonempty))
    return weighted / capital


def funding_pnl_series(combined_apr: pd.Series, capital: float) -> pd.Series:
    """Cumulative USD P&L from a 1h-indexed combined-APR series, on `capital` deployed.

    1h share of APR = APR / (24*365). Multiply by capital to get USD per hour, cumsum.
    """
    if combined_apr.empty:
        return pd.Series(dtype=float)
    per_hour_pct = combined_apr / (24 * 365)
    per_hour_usd = per_hour_pct * capital
    return per_hour_usd.cumsum()


# ---------------------------------------------------------------------------
# BTC drift (Scenario C only)
# ---------------------------------------------------------------------------

def btc_drift_pnl(btc_close: pd.Series, hourly_index: pd.DatetimeIndex,
                  collateral_usd: float = 50.0) -> tuple[pd.Series, pd.Series]:
    """Project BTC daily close onto the hourly funding grid; return (drift_pct, drift_pnl_usd).

    drift_pct[t] = (btc[t] - btc[0]) / btc[0]
    drift_pnl_usd[t] = collateral_usd * drift_pct[t]
    """
    if btc_close.empty or len(hourly_index) == 0:
        return pd.Series(dtype=float), pd.Series(dtype=float)
    proj = btc_close.reindex(hourly_index, method="ffill").bfill()
    p0 = proj.iloc[0]
    drift_pct = (proj - p0) / p0
    return drift_pct, drift_pct * collateral_usd


# ---------------------------------------------------------------------------
# Scenario assembly
# ---------------------------------------------------------------------------

def build_scenarios(df: pd.DataFrame, btc_close: pd.Series) -> dict[str, dict]:
    """Build the five-scenario result dict. Skips B and D if linear data missing.

    Scenario E (T-089): 3-leg with BTC hedge done on BitMEX inverse XBTUSD.
    Both ETH short and BTC short are inverse, BTC-margined contracts. The short
    XBTUSD leg hedges the BTC margin from the short ETHUSD leg to first order:
    a -X% BTC move drops both Leg 2's BTC margin USD value and Leg 3's BTC
    short PnL (which gains in BTC, mostly cancelling the margin loss).
    """
    eth_dydx        = hourly_apr_series(df, "dydx",   "ETH")
    btc_dydx        = hourly_apr_series(df, "dydx",   "BTC")
    eth_bitmex_inv  = hourly_apr_series(df, "bitmex", "ETH")
    btc_bitmex_inv  = hourly_apr_series(df, "bitmex", "BTC")
    eth_bitmex_lin  = hourly_apr_series(df, "bitmex", "ETH_USDT")
    btc_bitmex_lin  = hourly_apr_series(df, "bitmex", "BTC_USDT")

    log.info(f"  rows: eth_dydx={len(eth_dydx)} btc_dydx={len(btc_dydx)} "
             f"eth_bm_inv={len(eth_bitmex_inv)} eth_bm_lin={len(eth_bitmex_lin)} "
             f"btc_bm_lin={len(btc_bitmex_lin)}")

    scenarios: dict[str, dict] = {}

    # --- A: 3-leg BTC hedge on dYdX ---
    if not (eth_dydx.empty or eth_bitmex_inv.empty or btc_dydx.empty):
        legs = [
            (eth_dydx,       -1, LEG_NOTIONAL),  # long ETH dYdX
            (eth_bitmex_inv, +1, LEG_NOTIONAL),  # short ETHUSD BitMEX (inverse)
            (btc_dydx,       +1, LEG_NOTIONAL),  # short BTC dYdX → hedges BTC margin
        ]
        scenarios["A"] = {
            "label": "3-leg BTC hedge on dYdX",
            "topology": "long ETH dYdX | short ETHUSD BitMEX | short BTC dYdX",
            "capital": CAPITAL_3LEG,
            "fee_drag_apr": FEE_DRAG_3LEG_APR,
            "legs": legs,
            "n_legs": 3,
            "btc_drift": False,
        }

    # --- B: 3-leg BTC hedge on BitMEX (linear) ---
    if not (eth_dydx.empty or eth_bitmex_inv.empty or btc_bitmex_lin.empty):
        legs = [
            (eth_dydx,       -1, LEG_NOTIONAL),
            (eth_bitmex_inv, +1, LEG_NOTIONAL),
            (btc_bitmex_lin, +1, LEG_NOTIONAL),  # short XBTUSDT linear
        ]
        scenarios["B"] = {
            "label": "3-leg BTC hedge on BitMEX (linear)",
            "topology": "long ETH dYdX | short ETHUSD BitMEX | short XBTUSDT BitMEX",
            "capital": CAPITAL_3LEG,
            "fee_drag_apr": FEE_DRAG_3LEG_APR,
            "legs": legs,
            "n_legs": 3,
            "btc_drift": False,
        }
    else:
        log.warning("Scenario B skipped: no XBTUSDT (linear BTC) rows")

    # --- C: 2-leg unhedged (current MVP, inverse) ---
    if not (eth_dydx.empty or eth_bitmex_inv.empty):
        legs = [
            (eth_dydx,       -1, LEG_NOTIONAL),
            (eth_bitmex_inv, +1, LEG_NOTIONAL),
        ]
        scenarios["C"] = {
            "label": "2-leg unhedged (inverse)",
            "topology": "long ETH dYdX | short ETHUSD BitMEX",
            "capital": CAPITAL_2LEG_UNHEDGED,
            "fee_drag_apr": FEE_DRAG_2LEG_APR,
            "legs": legs,
            "n_legs": 2,
            "btc_drift": True,
        }

    # --- D: 2-leg linear ETHUSDT, no BTC ---
    if not (eth_dydx.empty or eth_bitmex_lin.empty):
        legs = [
            (eth_dydx,       -1, LEG_NOTIONAL),
            (eth_bitmex_lin, +1, LEG_NOTIONAL),
        ]
        scenarios["D"] = {
            "label": "2-leg linear ETHUSDT",
            "topology": "long ETH dYdX | short ETHUSDT BitMEX (linear)",
            "capital": CAPITAL_2LEG_LINEAR,
            "fee_drag_apr": FEE_DRAG_2LEG_APR,
            "legs": legs,
            "n_legs": 2,
            "btc_drift": False,
        }
    else:
        log.warning("Scenario D skipped: no ETHUSDT (linear ETH) rows")

    # --- E: 3-leg BTC hedge on BitMEX inverse (T-089) ---
    # Both BitMEX shorts are inverse (BTC-margined). Leg 3 (short XBTUSD) hedges
    # the BTC margin posted for Leg 2 (short ETHUSD): if BTC drops X%, the BTC
    # margin loses X% in USD; the short XBTUSD position gains in BTC terms,
    # which converts back to a USD gain that offsets the margin loss to first
    # order. The funding-only APR is the headline metric; drift residual is a
    # near-zero footnote (drift_residual_after_hedge_E ≈ 0).
    if not (eth_dydx.empty or eth_bitmex_inv.empty or btc_bitmex_inv.empty):
        legs = [
            (eth_dydx,       -1, LEG_NOTIONAL),  # long ETH dYdX (USDC)
            (eth_bitmex_inv, +1, LEG_NOTIONAL),  # short ETHUSD BitMEX (BTC margin)
            (btc_bitmex_inv, +1, LEG_NOTIONAL),  # short XBTUSD BitMEX (BTC margin) — hedge
        ]
        scenarios["E"] = {
            "label": "3-leg BTC hedge on BitMEX (inverse)",
            "topology": "long ETH dYdX | short ETHUSD BitMEX | short XBTUSD BitMEX",
            "capital": CAPITAL_3LEG,
            "fee_drag_apr": FEE_DRAG_3LEG_APR,
            "legs": legs,
            "n_legs": 3,
            "btc_drift": False,
        }

    # Compute combined APR + cumulative funding P&L
    for sid, s in scenarios.items():
        s["combined_apr"] = compute_scenario(s["legs"], s["capital"])
        s["funding_pnl"] = funding_pnl_series(s["combined_apr"], s["capital"])
        s["per_leg_apr"] = [(sign, notl, ser * sign * notl / s["capital"])
                            for ser, sign, notl in s["legs"]]

    # BTC drift only for Scenario C
    if "C" in scenarios and not scenarios["C"]["combined_apr"].empty:
        idx = scenarios["C"]["combined_apr"].index
        drift_pct, drift_pnl = btc_drift_pnl(btc_close, idx, collateral_usd=LEG_NOTIONAL)
        scenarios["C"]["btc_drift_pct"] = drift_pct
        scenarios["C"]["btc_drift_pnl"] = drift_pnl

    # Sanity: drift residual after hedge for A, B, E (should be ~0 by construction in this model)
    # For Scenario E both ETH-short and BTC-short are inverse contracts (BTC-settled).
    # First-order algebra: $50 BTC margin loses $50·dX in USD when BTC drops by dX.
    # The short XBTUSD position with $50 USD notional gains ($50/P0)·(P0 − P)
    # = $50·dX in USD. Net residual ≈ 0; second-order term scales with dX² and is
    # bounded by ±$1 over 90d for ±20% BTC moves on $50 notional.
    for sid in ("A", "B", "E"):
        if sid in scenarios:
            scenarios[sid]["drift_residual_after_hedge"] = 0.0

    return scenarios


# ---------------------------------------------------------------------------
# Stats per scenario (mean APR gross/net, std, weekly best/worst, flips)
# ---------------------------------------------------------------------------

def scenario_stats(s: dict) -> dict:
    apr = s["combined_apr"]
    if apr.empty:
        return {
            "mean_gross": float("nan"), "mean_net": float("nan"),
            "std_apr": float("nan"), "best_week": float("nan"),
            "worst_week": float("nan"), "flips": 0,
            "sample_days": 0,
        }
    weekly = apr.resample("7D").mean()
    flips = int(((apr > 0) != (apr.shift() > 0)).sum())
    return {
        "mean_gross": float(apr.mean()),
        "mean_net":   float(apr.mean() - s["fee_drag_apr"]),
        "std_apr":    float(apr.std()),
        "best_week":  float(weekly.max()) if not weekly.empty else float("nan"),
        "worst_week": float(weekly.min()) if not weekly.empty else float("nan"),
        "flips":      flips,
        "sample_days": (apr.index.max() - apr.index.min()).total_seconds() / 86400,
    }


# ---------------------------------------------------------------------------
# Plot helpers
# ---------------------------------------------------------------------------

def _png_b64(fig) -> str:
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=110, bbox_inches="tight")
    plt.close(fig)
    return base64.b64encode(buf.getvalue()).decode()


def plot_per_leg_weekly(s: dict, sid: str) -> str:
    """Stacked-bar weekly per-leg APR contribution."""
    if s["combined_apr"].empty:
        return ""
    leg_labels = ["leg1 (long ETH dYdX)", "leg2 (short BitMEX ETH)", "leg3 (short BTC hedge)"]
    fig, ax = plt.subplots(figsize=(11, 4))
    weekly_combined = s["combined_apr"].resample("7D").mean() * 100
    bottom = np.zeros(len(weekly_combined))
    for i, (sign, notl, contrib_series) in enumerate(s["per_leg_apr"]):
        weekly = contrib_series.resample("7D").mean() * 100
        weekly = weekly.reindex(weekly_combined.index).fillna(0)
        ax.bar(weekly_combined.index, weekly.values, bottom=bottom,
               width=5, label=leg_labels[i] if i < len(leg_labels) else f"leg{i+1}", alpha=0.75)
        bottom += weekly.values
    ax.plot(weekly_combined.index, weekly_combined.values, "k-",
            linewidth=1.4, label="combined APR")
    ax.axhline(0, color="grey", linewidth=0.5)
    ax.set_title(f"Scenario {sid}: weekly per-leg APR contribution (capital-weighted)")
    ax.set_ylabel("APR (%)")
    ax.legend(loc="best", fontsize=8)
    ax.grid(True, alpha=0.3)
    return _png_b64(fig)


def plot_cumulative_pnl(s: dict, sid: str) -> str:
    """Cumulative funding P&L; for Scenario C also overlay funding+BTC drift."""
    if s["funding_pnl"].empty:
        return ""
    fig, ax = plt.subplots(figsize=(11, 4))
    ax.plot(s["funding_pnl"].index, s["funding_pnl"].values,
            color="steelblue", label="funding P&L only", linewidth=1.4)
    if sid == "C" and "btc_drift_pnl" in s:
        combined = s["funding_pnl"] + s["btc_drift_pnl"]
        ax.plot(combined.index, combined.values, color="firebrick",
                label="funding + BTC drift", linewidth=1.4)
        ax.fill_between(combined.index, s["funding_pnl"].values, combined.values,
                        color="firebrick", alpha=0.15)
    ax.set_title(f"Scenario {sid} ({s['label']}): cumulative P&L on ${s['capital']:.0f} deployed")
    ax.set_ylabel("USD P&L")
    ax.axhline(0, color="grey", linewidth=0.5)
    ax.legend(loc="best", fontsize=9)
    ax.grid(True, alpha=0.3)
    return _png_b64(fig)


# ---------------------------------------------------------------------------
# HTML
# ---------------------------------------------------------------------------

HTML_TMPL = """<!doctype html>
<html><head><meta charset="utf-8"><title>T-087 — 3-scenario funding-arb APR</title>
<style>
  body {{ font-family: -apple-system, sans-serif; margin: 24px; color:#222; max-width: 1200px; }}
  h1 {{ font-size: 22px; }} h2 {{ font-size: 17px; margin-top: 28px; }}
  h3 {{ font-size: 15px; margin-top: 18px; }}
  table {{ border-collapse: collapse; font-size: 13px; }}
  th, td {{ border: 1px solid #ccc; padding: 4px 8px; text-align: right; }}
  th {{ background: #eee; }} td.l {{ text-align: left; }}
  .verdict {{ padding: 10px; border-left: 4px solid #888; background: #f7f7f7; margin: 12px 0; }}
  .ok {{ border-left-color: #2c7; }} .warn {{ border-left-color: #f80; }}
  .bad {{ border-left-color: #c33; }}
  pre {{ background: #f7f7f7; padding: 10px; font-size: 12px; overflow-x: auto; }}
  img {{ max-width: 100%; }}
  .skipped {{ color: #888; }}
</style></head>
<body>
<h1>T-087 — Three-scenario funding-arb APR comparison (90 day)</h1>
<p><b>Run:</b> {run_ts} UTC<br>
   <b>Source:</b> {source}<br>
   <b>Window:</b> {start} → {end} ({days} days)<br>
   <b>Sizing:</b> $50 per primary leg. 2-leg fee drag = {drag2:.0f} bps APR;
       3-leg fee drag = {drag3:.0f} bps APR (5 bps taker × {legs} fees / 30-day hold).</p>

{skipped_block}

<h2>Top-level summary</h2>
{summary_table}

<h2>Final verdict</h2>
<div class="verdict {verdict_class}"><pre>{verdict_text}</pre></div>

<h2>Worst-case BTC stress (one-time -30%, applied at end of window)</h2>
{stress_table}
<p><em>Stress logic: Scenarios A/B/E hold a short-BTC hedge → drift cancels
   (in A/B short BTC is USDC-settled on dYdX or USDT-settled on BitMEX linear;
   in E both ETH and BTC shorts are inverse on BitMEX, the short XBTUSD leg
   offsets the BTC margin loss to first order). Scenario C holds $50 unhedged
   BTC margin → realized PnL = funding 90d + (-30%) × $50 = funding − $15.
   Scenario D has no BTC exposure.</em></p>

<h2>Per-scenario detail</h2>
{detail_blocks}

<h2>Caveats</h2>
<ul>
  <li>Funding rates are forward-filled from native interval (1h on dYdX, 8h on
      BitMEX) onto a common 1h grid. APR is annualized as
      <code>rate × (24 / interval_h) × 365</code>.</li>
  <li>BTC drift uses BitMEX XBTUSD daily close as the BTC/USD reference. If the
      script ran in synthetic mode, drift comes from a planted price series.</li>
  <li>Fee drag assumes taker on every leg and a 30-day hold. Maker rebates or
      longer holds would shift the net APR materially.</li>
  <li>Scenarios A/B "drift_residual_after_hedge ≈ 0" is the modeling assumption
      that the short-BTC leg hedges the long-BTC margin perfectly. In reality
      basis between dYdX BTC perp and BitMEX BTC inverse is non-zero.</li>
  <li>Scenario E uses two BitMEX inverse contracts (ETHUSD + XBTUSD), both
      BTC-margined. The short XBTUSD leg neutralizes the BTC margin from the
      short ETHUSD leg to first order; second-order PnL (the inverse-payoff
      convexity) is ≤ ±$1 over 90 days for ±20% BTC moves on $50 notional, so
      we report drift_residual_after_hedge_E ≈ 0 but flag the convexity as a
      footnote a live operator should check.</li>
  <li>Scenario C "BTC drift PnL" assumes the position was opened 90 days ago
      and held continuously. A live operator who entered at a different time
      would see a different drift.</li>
</ul>

</body></html>
"""


def fmt_pct(x: float) -> str:
    return f"{x*100:+.2f}%" if not (x is None or pd.isna(x)) else "—"


def fmt_usd(x: float) -> str:
    return f"${x:+.2f}" if not (x is None or pd.isna(x)) else "—"


def render_summary_table(scenarios: dict[str, dict], stats: dict[str, dict]) -> str:
    rows = []
    order = ["A", "B", "C", "D", "E"]
    for sid in order:
        if sid not in scenarios:
            rows.append({
                "Scenario": sid, "Topology": "N/A — data missing, run fetcher",
                "Mean APR (gross)": "—", "Mean APR (net)": "—",
                "Std (90d)": "—", "Best week": "—", "Worst week": "—",
                "BTC drift": "n/a", "Funding flips": "—",
                "Capital ($)": "—", "Net APR / capital": "—",
            })
            continue
        s = scenarios[sid]; st = stats[sid]
        if sid == "C" and "btc_drift_pct" in s and not s["btc_drift_pct"].empty:
            drift = f"{s['btc_drift_pct'].iloc[-1]*100:+.1f}% over window"
        else:
            drift = "n/a (hedged)" if sid in ("A", "B", "E") else "n/a"
        rows.append({
            "Scenario": sid,
            "Topology": s["label"],
            "Mean APR (gross)": fmt_pct(st["mean_gross"]),
            "Mean APR (net)": fmt_pct(st["mean_net"]),
            "Std (90d)": fmt_pct(st["std_apr"]),
            "Best week": fmt_pct(st["best_week"]),
            "Worst week": fmt_pct(st["worst_week"]),
            "BTC drift": drift,
            "Funding flips": st["flips"],
            "Capital ($)": f"${s['capital']:.0f}",
            "Net APR / capital": fmt_pct(st["mean_net"]),
        })
    return pd.DataFrame(rows).to_html(index=False, border=0, classes="t")


def render_stress_table(scenarios: dict[str, dict], stats: dict[str, dict]) -> str:
    """Realized PnL on $capital after 90 days of funding plus a one-time BTC -30% shock."""
    rows = []
    order = ["A", "B", "C", "D", "E"]
    for sid in order:
        if sid not in scenarios:
            continue
        s = scenarios[sid]; st = stats[sid]
        days = max(1.0, st["sample_days"])
        funding_usd = st["mean_net"] * (days / 365) * s["capital"]
        if sid == "C":
            stress_usd = funding_usd - LEG_NOTIONAL * BTC_STRESS_DROP
            note = f"funding {fmt_usd(funding_usd)} − $15.00 BTC shock"
        else:
            stress_usd = funding_usd
            note = "BTC hedged" if sid in ("A", "B", "E") else "no BTC exposure"
        rows.append({
            "Scenario": sid,
            "Topology": s["label"],
            "Funding PnL (90d, net of fees)": fmt_usd(funding_usd),
            "BTC −30% shock": fmt_usd(-LEG_NOTIONAL * BTC_STRESS_DROP) if sid == "C" else "n/a",
            "Realized PnL after stress": fmt_usd(stress_usd),
            "Note": note,
        })
    return pd.DataFrame(rows).to_html(index=False, border=0, classes="t")


def render_verdict(scenarios: dict[str, dict], stats: dict[str, dict]) -> tuple[str, str]:
    if not stats:
        return "warn", "INCONCLUSIVE — no scenarios computed."
    ranked = sorted(
        ((sid, stats[sid]["mean_net"], scenarios[sid]) for sid in stats
         if not pd.isna(stats[sid]["mean_net"])),
        key=lambda t: t[1], reverse=True,
    )
    if not ranked:
        return "warn", "INCONCLUSIVE — no valid net APRs."
    best_sid, best_apr, best_s = ranked[0]
    lines = ["RANKED BY NET APR ON CAPITAL:"]
    for i, (sid, apr, s) in enumerate(ranked, start=1):
        days = max(1.0, stats[sid]["sample_days"])
        usd_per_window = apr * (days / 365) * s["capital"]
        lines.append(f"  {i}. Scenario {sid} ({s['label']}): "
                     f"{apr*100:+.2f}% APR  ({fmt_usd(usd_per_window)} net per ${s['capital']:.0f} over {days:.0f}d)")
    lines.append("")
    lines.append("RANKED BY OPERATIONAL SIMPLICITY:")
    lines.append("  1. Scenario D — 2 legs, USDT-stable, no BTC drift, no hedge needed")
    lines.append("  2. Scenario C — 2 legs but unhedged BTC margin drifts")
    lines.append("  3. Scenario A / B / E — 3 legs, more complex")
    lines.append("")
    lines.append("RECOMMENDED:")

    d_apr = stats.get("D", {}).get("mean_net")
    verdict_class = "ok"
    if d_apr is not None and not pd.isna(d_apr):
        if abs(d_apr - best_apr) <= 0.05:
            lines.append(f"  Scenario D — within 5 p.p. of best ({best_apr*100:+.2f}% vs "
                         f"D {d_apr*100:+.2f}%). Pick D for simplicity.")
        elif best_sid in ("A", "B", "E"):
            lines.append(f"  Scenario {best_sid} — yields {best_apr*100:+.2f}% vs D "
                         f"{d_apr*100:+.2f}% (Δ {(best_apr-d_apr)*100:+.2f} p.p.). "
                         "Trade complexity for yield.")
            verdict_class = "warn"
        elif best_sid == "C":
            lines.append(f"  Scenario C dominates after BTC drift ({best_apr*100:+.2f}%). "
                         "Uncommon but possible — verify BTC drift trajectory before committing.")
            verdict_class = "warn"
        else:
            lines.append(f"  Scenario {best_sid} — best raw APR.")
    else:
        if best_sid == "A":
            lines.append("  Scenario A — best available. Linear data missing so "
                         "Scenarios B/D not evaluated; rerun once T-086 fetcher has run.")
            verdict_class = "warn"
        elif best_sid == "C":
            lines.append("  Scenario C — best available. Linear data missing; "
                         "rerun once T-086 fetcher has populated XBTUSDT/ETHUSDT history.")
            verdict_class = "warn"
        elif best_sid == "E":
            lines.append("  Scenario E — best available given missing linear data. "
                         "Rerun once T-086 fetcher has populated XBTUSDT/ETHUSDT history "
                         "to compare against B/D.")
            verdict_class = "warn"
        else:
            lines.append(f"  Scenario {best_sid} — best available given missing linear data.")
            verdict_class = "warn"
    return verdict_class, "\n".join(lines)


def render_detail_block(sid: str, s: dict, st: dict) -> str:
    legs_html = "<br>".join(
        f"leg{i+1}: notional ${notl:.0f}, sign {'+' if sign>0 else '−'} (short)" if sign>0
        else f"leg{i+1}: notional ${notl:.0f}, sign − (long)"
        for i, (_, sign, notl) in enumerate(s["legs"])
    )
    weekly_b64 = plot_per_leg_weekly(s, sid)
    pnl_b64 = plot_cumulative_pnl(s, sid)
    parts = [f"<h3>Scenario {sid} — {s['label']}</h3>",
             f"<p><b>Topology:</b> {s['topology']}<br>"
             f"<b>Capital deployed:</b> ${s['capital']:.0f} &nbsp; "
             f"<b>Fee drag:</b> {s['fee_drag_apr']*100:.2f}% APR &nbsp; "
             f"<b>Sample days:</b> {st['sample_days']:.1f}<br>"
             f"<b>Mean APR (gross):</b> {fmt_pct(st['mean_gross'])} &nbsp; "
             f"<b>Mean APR (net):</b> {fmt_pct(st['mean_net'])}<br>"
             f"{legs_html}</p>"]
    if weekly_b64:
        parts.append(f"<img src='data:image/png;base64,{weekly_b64}'>")
    if pnl_b64:
        parts.append(f"<img src='data:image/png;base64,{pnl_b64}'>")
    if sid == "C" and "btc_drift_pct" in s and not s["btc_drift_pct"].empty:
        parts.append(
            f"<p><b>BTC drift over window:</b> "
            f"{s['btc_drift_pct'].iloc[-1]*100:+.2f}% (final) — "
            f"realized PnL on $50 collateral: "
            f"{fmt_usd(s['btc_drift_pnl'].iloc[-1])}.</p>"
        )
    if sid in ("A", "B"):
        parts.append("<p><b>drift_residual_after_hedge:</b> 0.00 "
                     "(short-BTC leg cancels BitMEX BTC margin drift by construction).</p>")
    if sid == "E":
        parts.append("<p><b>drift_residual_after_hedge_E:</b> 0.00 "
                     "(short XBTUSD inverse leg neutralizes the BTC margin "
                     "from short ETHUSD to first order; second-order term is "
                     "≤ ±$1 over 90d for ±20% BTC moves on $50 notional).</p>")
    return "\n".join(parts)


def render_html(scenarios: dict[str, dict], stats: dict[str, dict],
                source: str) -> str:
    if scenarios:
        first_sid = next(iter(scenarios))
        idx = scenarios[first_sid]["combined_apr"].index
        if len(idx):
            start = idx.min().strftime("%Y-%m-%d")
            end = idx.max().strftime("%Y-%m-%d")
            days = (idx.max() - idx.min()).days
        else:
            start = end = "—"; days = 0
    else:
        start = end = "—"; days = 0

    skipped = [sid for sid in ("A", "B", "C", "D", "E") if sid not in scenarios]
    if skipped:
        skipped_block = (
            f"<div class='verdict warn'><b>Skipped scenarios:</b> "
            f"{', '.join(skipped)} — required data missing from "
            f"funding_rates_historical (likely T-086 fetcher hasn't been run "
            f"for canonical symbols BTC_USDT/ETH_USDT on this DB yet). "
            f"To populate: run on the analyzer host: "
            f"<code>docker exec arb-analyzer python3 /app/funding_research/fetch.py "
            f"--exchange bitmex --symbol BTC_USDT --days 90</code> and the same "
            f"for <code>--symbol ETH_USDT</code>, then re-run this script.</div>"
        )
    else:
        skipped_block = ""

    verdict_class, verdict_text = render_verdict(scenarios, stats)
    summary = render_summary_table(scenarios, stats)
    stress = render_stress_table(scenarios, stats)
    details = "\n".join(render_detail_block(sid, scenarios[sid], stats[sid])
                        for sid in ("A", "B", "C", "D", "E") if sid in scenarios)

    return HTML_TMPL.format(
        run_ts=datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        source=source,
        start=start, end=end, days=days,
        drag2=FEE_DRAG_2LEG_APR * 1e4, drag3=FEE_DRAG_3LEG_APR * 1e4, legs="4 / 6",
        skipped_block=skipped_block,
        summary_table=summary,
        verdict_class=verdict_class,
        verdict_text=verdict_text,
        stress_table=stress,
        detail_blocks=details,
    )


# ---------------------------------------------------------------------------
# Synthetic mode — plant known funding rates and BTC drift, recover scenarios
# ---------------------------------------------------------------------------

def make_synthetic(seed: int = 11, days: int = 90) -> tuple[pd.DataFrame, pd.Series, dict]:
    """
    Plant constant funding rates and a deterministic BTC drift; return (df, btc_close, planted).

    Planted (per-period) funding (we bake constants so APR ≈ planted_apr):
      dydx ETH:        per-1h  rate r → APR = r * 24 * 365
      dydx BTC:        per-1h
      bitmex ETH inv:  per-8h  rate r → APR = r * 3 * 365
      bitmex BTC inv:  per-8h
      bitmex ETH lin:  per-8h
      bitmex BTC lin:  per-8h
    """
    rng = np.random.default_rng(seed)
    end = datetime.now(tz=timezone.utc).replace(minute=0, second=0, microsecond=0)
    end = end - timedelta(hours=end.hour % 8)
    start = end - timedelta(days=days)
    dydx_ts = pd.date_range(start, end, freq="1h", tz="UTC")
    bm_ts = pd.date_range(start, end, freq="8h", tz="UTC")

    # Planted APRs (gross, before fees):
    planted = {
        "eth_dydx_apr":       0.10,   # +10% APR funding (longs PAY → leg1 collects -10%)
        "btc_dydx_apr":       0.05,   # +5% (longs PAY → leg3 short collects +5%)
        "eth_bitmex_inv_apr": 0.20,   # +20% (shorts collect +20%)
        "btc_bitmex_inv_apr": 0.08,
        "eth_bitmex_lin_apr": 0.18,   # similar ETH funding on linear (slightly less)
        "btc_bitmex_lin_apr": 0.06,
    }

    def to_per_period(apr: float, interval_h: int) -> float:
        return apr / ((24 / interval_h) * 365)

    rows = []
    # Add tiny noise so std/flips are non-zero but mean ≈ planted.
    noise = lambda n, s=1e-7: rng.normal(0, s, size=n)
    for ts, n_ in zip(dydx_ts, noise(len(dydx_ts))):
        rows.append(("dydx", "ETH", ts, to_per_period(planted["eth_dydx_apr"], 1) + n_, 1))
    for ts, n_ in zip(dydx_ts, noise(len(dydx_ts))):
        rows.append(("dydx", "BTC", ts, to_per_period(planted["btc_dydx_apr"], 1) + n_, 1))
    for ts, n_ in zip(bm_ts, noise(len(bm_ts))):
        rows.append(("bitmex", "ETH", ts, to_per_period(planted["eth_bitmex_inv_apr"], 8) + n_, 8))
    for ts, n_ in zip(bm_ts, noise(len(bm_ts))):
        rows.append(("bitmex", "BTC", ts, to_per_period(planted["btc_bitmex_inv_apr"], 8) + n_, 8))
    for ts, n_ in zip(bm_ts, noise(len(bm_ts))):
        rows.append(("bitmex", "ETH_USDT", ts, to_per_period(planted["eth_bitmex_lin_apr"], 8) + n_, 8))
    for ts, n_ in zip(bm_ts, noise(len(bm_ts))):
        rows.append(("bitmex", "BTC_USDT", ts, to_per_period(planted["btc_bitmex_lin_apr"], 8) + n_, 8))

    df = pd.DataFrame(rows, columns=["exchange", "symbol", "funding_ts", "rate", "interval_hours"])
    df["funding_ts"] = pd.to_datetime(df["funding_ts"], utc=True)

    # BTC daily close: linear drift -10% over the window (ends 0.9× start).
    btc_days = pd.date_range(pd.Timestamp(start).normalize(),
                              pd.Timestamp(end).normalize(),
                              freq="1D", tz="UTC")
    p0 = 60000.0
    btc_close = pd.Series(np.linspace(p0, p0 * 0.9, len(btc_days)), index=btc_days)
    planted["btc_drift_end_pct"] = -0.10

    # Compute expected combined APRs for sanity-check assertions:
    # Scenario A: combined = (-10 + 20 + 5) / 3 = 5.0% gross
    planted["A_combined_apr"] = (-planted["eth_dydx_apr"]
                                 + planted["eth_bitmex_inv_apr"]
                                 + planted["btc_dydx_apr"]) / 3
    # Scenario B: combined = (-10 + 20 + 6) / 3 = 5.33% gross
    planted["B_combined_apr"] = (-planted["eth_dydx_apr"]
                                 + planted["eth_bitmex_inv_apr"]
                                 + planted["btc_bitmex_lin_apr"]) / 3
    # Scenario C: combined funding only = (-10 + 20) / 3 = 3.33% (capital $150)
    planted["C_combined_apr"] = (-planted["eth_dydx_apr"]
                                 + planted["eth_bitmex_inv_apr"]) * LEG_NOTIONAL / CAPITAL_2LEG_UNHEDGED
    # Scenario D: combined = (-10 + 18) / 2 = 4.0% (capital $100)
    planted["D_combined_apr"] = (-planted["eth_dydx_apr"]
                                 + planted["eth_bitmex_lin_apr"]) * LEG_NOTIONAL / CAPITAL_2LEG_LINEAR
    # Scenario E (T-089): combined = (-10 + 20 + 8) / 3 = 6.0% (capital $150)
    planted["E_combined_apr"] = (-planted["eth_dydx_apr"]
                                 + planted["eth_bitmex_inv_apr"]
                                 + planted["btc_bitmex_inv_apr"]) / 3
    return df, btc_close, planted


def run_synthetic_smoke(df: pd.DataFrame, btc_close: pd.Series,
                        planted: dict) -> dict:
    scenarios = build_scenarios(df, btc_close)
    stats = {sid: scenario_stats(s) for sid, s in scenarios.items()}
    recovered = {}
    for sid in ("A", "B", "C", "D", "E"):
        recovered[sid] = stats.get(sid, {}).get("mean_gross", float("nan"))
    return {
        "scenarios": scenarios, "stats": stats, "recovered": recovered,
        "planted": planted,
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    default_out = os.path.join(
        os.path.dirname(__file__), "output",
        f"three_scenario_apr_{datetime.now().strftime('%Y-%m-%d')}.html",
    )
    ap.add_argument("--out", default=default_out)
    ap.add_argument("--synthetic", action="store_true",
                    help="skip DB+network, use planted data to verify scenario math")
    args = ap.parse_args()

    os.makedirs(os.path.dirname(args.out), exist_ok=True)

    if args.synthetic:
        log.info("Synthetic mode: planted funding rates + −10%% BTC drift over 90d.")
        df, btc_close, planted = make_synthetic()
        result = run_synthetic_smoke(df, btc_close, planted)
        log.info("Synthetic recovery (planted vs recovered combined gross APR):")
        for sid in ("A", "B", "C", "D", "E"):
            p = planted[f"{sid}_combined_apr"]
            r = result["recovered"][sid]
            ok = "ok" if (not np.isnan(r) and abs(r - p) < 1e-3) else "DIFF"
            log.info(f"  Scenario {sid}: planted={p*100:+.4f}% "
                     f"recovered={r*100:+.4f}% ({ok})")
        scenarios = result["scenarios"]
        stats = result["stats"]
        source = "synthetic data (smoke test, no DB / no network)"
    else:
        log.info("Loading from DB...")
        df = load_from_db()
        log.info(f"Rows: {len(df)} exchanges={sorted(df['exchange'].unique())} "
                 f"symbols={sorted(df['symbol'].unique())}")
        if df.empty:
            log.error("funding_rates_historical empty — nothing to compute.")
            return
        win_end = df["funding_ts"].max()
        win_start = win_end - timedelta(days=95)
        log.info(f"Fetching BTC daily close for [{win_start} → {win_end}]")
        try:
            btc_close = load_btc_daily_price(win_start.to_pydatetime(), win_end.to_pydatetime())
            log.info(f"  BTC close: {len(btc_close)} daily points "
                     f"first={btc_close.iloc[0]:.0f} last={btc_close.iloc[-1]:.0f}")
        except Exception as e:
            log.warning(f"BTC price fetch failed: {e}; Scenario C drift will be empty.")
            btc_close = pd.Series(dtype=float)
        scenarios = build_scenarios(df, btc_close)
        stats = {sid: scenario_stats(s) for sid, s in scenarios.items()}
        source = f"funding_rates_historical (DB) + BitMEX XBTUSD daily close"

    log.info(f"Computed scenarios: {sorted(scenarios.keys())}")
    for sid in ("A", "B", "C", "D", "E"):
        if sid in stats:
            log.info(f"  {sid}: mean_gross={stats[sid]['mean_gross']*100:+.2f}% "
                     f"mean_net={stats[sid]['mean_net']*100:+.2f}% "
                     f"sample_days={stats[sid]['sample_days']:.0f}")

    html = render_html(scenarios, stats, source)
    with open(args.out, "w") as f:
        f.write(html)
    log.info(f"Wrote {args.out}")


if __name__ == "__main__":
    main()

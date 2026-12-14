# 2026.12.14 - OKX Web3 DEX Hot Tokens Dashboard (based on tmdb_charts.py)
import os
import dash
import numpy as np
import pandas as pd
import plotly.express as px
import dash_bootstrap_components as dbc
from dash import html, dcc, Input, Output, callback
from sqlalchemy import create_engine

# -------------------------------------------------
# CONFIG
# -------------------------------------------------
DB_CONFIG = os.getenv("DATABASE_URL", "postgresql+psycopg://sql_admin:sql_pass@postgresql:5432/n8n")
if DB_CONFIG.startswith("postgresql://"):
    DB_CONFIG = DB_CONFIG.replace("postgresql://", "postgresql+psycopg://", 1)

TABLE = "bronze.okx_dex_tokens"

sql_engine = create_engine(
    DB_CONFIG,
    pool_size=5,
    max_overflow=10,
    pool_pre_ping=True,
    pool_recycle=1800,
    connect_args={"connect_timeout": 5, "keepalives": 1, "keepalives_idle": 30, "keepalives_interval": 10, "keepalives_count": 5},
)

dash.register_page(__name__, icon="fa-solid fa-fire", name="OKX DEX Tokens", order=6)

# -------------------------------------------------
# STYLE & CONSTANTS
# -------------------------------------------------
CARD_STYLE = {
    "background": "rgba(255, 255, 255, 0.03)",
    "backdrop-filter": "blur(10px)",
    "border-radius": "15px",
    "border": "1px solid rgba(255, 255, 255, 0.1)",
    "padding": "15px",
    "width": "100%",
}

ACCENT = "#00d084"
DASH_ID_TAG = "okx-dex"

CHAIN_ORDER = [
    ("solana",    "Solana (SOL)"),
    ("base",      "Base (ETH)"),
    ("bsc",       "BNB Chain (BSC)"),
    ("robinhood", "Robinhood Chain"),
]

CHAIN_COLORS = {
    "solana":    "#9945FF",
    "base":      "#0052FF",
    "bsc":       "#F3BA2F",
    "robinhood": "#00C805",
}


# -------------------------------------------------
# LAYOUT
# -------------------------------------------------
layout = dbc.Container([

    dbc.Row([
        dbc.Col([
            html.H2("OKX Web3 DEX Hot Tokens", className="text-light fw-bold mb-0"),
            html.P(id=f"{DASH_ID_TAG}-metrics-update", className="text-muted small mb-0"),
        ], md=6),
        dbc.Col([
            html.Div([
                dbc.RadioItems(
                    id=f"{DASH_ID_TAG}-top-n",
                    options=[{"label": "Top 25", "value": 25}, {"label": "Top 50", "value": 50}],
                    value=25,
                    inline=True,
                    className="small text-light me-4",
                ),
                dbc.RadioItems(
                    id=f"{DASH_ID_TAG}-sort-by",
                    options=[
                        {"label": "Vol 24h", "value": "volume"},
                        {"label": "Change %", "value": "change"},
                        {"label": "Vol/MCap", "value": "vol_mcap"},
                        {"label": "MCap", "value": "market_cap"},
                    ],
                    value="volume",
                    inline=True,
                    className="small text-light",
                ),
            ], className="d-flex justify-content-md-end align-items-center h-100 mt-2 mt-md-0")
        ], md=6),
    ], className="mb-3"),

    dcc.Interval(id=f"{DASH_ID_TAG}-refresh", interval=60000),

    # MINI CHARTS (1x3 összefoglaló)
    dbc.Row(id=f"{DASH_ID_TAG}-mini-charts", className="g-3 mb-3"),

    # 2x2 CHAIN TABLES
    dbc.Row(id=f"{DASH_ID_TAG}-chain-grid", className="g-3 mb-3"),

], fluid=True)


# -------------------------------------------------
# HELPERS
# -------------------------------------------------
def _fmt_usd(val) -> str:
    if pd.isna(val) or val is None:
        return "-"
    v = float(val)
    if v >= 1_000_000:
        return f"${v / 1_000_000:.2f}M"
    if v >= 1_000:
        return f"${v / 1_000:.1f}K"
    return f"${v:.0f}"


def _fmt_price(val) -> str:
    if pd.isna(val) or val is None:
        return "-"
    v = float(val)
    if v >= 1.0:
        return f"${v:,.2f}"
    if v >= 0.01:
        return f"${v:.4f}"
    if v >= 0.0001:
        return f"${v:.6f}"
    return f"${v:.2e}"


def _fmt_age(first_ts, ref_ts) -> str:
    if pd.isna(first_ts) or pd.isna(ref_ts):
        return "-"
    delta_h = max(0.0, (ref_ts - first_ts).total_seconds() / 3600.0)
    if delta_h < 24:
        return f"{int(delta_h)}h"
    days = int(delta_h // 24)
    if days < 365:
        return f"{days}d"
    return f"{days // 365}y"


def make_chart_card(title: str, fig, md_col: int = 4):
    fig.update_layout(
        height=220,
        margin=dict(l=10, r=10, t=25, b=10),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="white", size=11),
        template="plotly_dark",
    )
    return dbc.Col([
        html.Div([
            html.H6(title, className="mb-2", style={"color": ACCENT, "fontWeight": "500"}),
            dcc.Graph(figure=fig, config={"displayModeBar": False}, style={"height": "230px"}),
        ], style=CARD_STYLE)
    ], md=md_col)


def build_chain_table_card(chain_key: str, chain_label: str, df_chain: pd.DataFrame, ref_ts, top_n: int):
    color = CHAIN_COLORS.get(chain_key, ACCENT)
    total_vol = df_chain["volume"].sum()
    total_liq = df_chain["liquidity"].sum()
    sub = df_chain.head(top_n)

    header = html.Thead(html.Tr([
        html.Th("#", className="text-muted"),
        html.Th("Token"),
        html.Th("Age", className="text-end"),
        html.Th("Price", className="text-end"),
        html.Th("MCap", className="text-end"),
        html.Th("Liq", className="text-end"),
        html.Th("Vol 24h", className="text-end"),
        html.Th("Chg %", className="text-end"),
        html.Th("Hld", className="text-end"),
        html.Th("T10%", className="text-end"),
    ], style={"fontSize": "11px", "borderBottom": "1px solid rgba(255,255,255,0.12)"}))

    rows = []
    for idx, (_, r) in enumerate(sub.iterrows(), start=1):
        chg = r["change"]
        chg_str = f"{chg:+.1f}%" if pd.notna(chg) else "-"
        chg_color = "#00d084" if (pd.notna(chg) and chg > 0) else ("#ff4d4f" if (pd.notna(chg) and chg < 0) else "#aaa")

        t10 = r["top10_hold_percent"]
        t10_str = f"{t10:.0f}%" if pd.notna(t10) else "-"
        hld_str = f"{int(r['holders']):,}" if pd.notna(r["holders"]) else "-"

        okx_url = f"https://web3.okx.com/token/{chain_key}/{r['token_address']}"
        sym_short = str(r["symbol"])[:12]

        rows.append(html.Tr([
            html.Td(idx, className="text-muted"),
            html.Td(
                html.A(sym_short, href=okx_url, target="_blank", title=f"{r['name']} ({r['token_address']})",
                       style={"color": "#fff", "fontWeight": "600", "textDecoration": "none"})
            ),
            html.Td(_fmt_age(r["first_trade_time"], ref_ts), className="text-end text-muted"),
            html.Td(_fmt_price(r["price"]), className="text-end"),
            html.Td(_fmt_usd(r["market_cap"]), className="text-end"),
            html.Td(_fmt_usd(r["liquidity"]), className="text-end"),
            html.Td(_fmt_usd(r["volume"]), className="text-end fw-semibold"),
            html.Td(chg_str, className="text-end fw-semibold", style={"color": chg_color}),
            html.Td(hld_str, className="text-end"),
            html.Td(t10_str, className="text-end text-muted"),
        ], style={"fontSize": "11.5px", "whiteSpace": "nowrap"}))

    table = dbc.Table(
        [header, html.Tbody(rows)],
        hover=True,
        responsive=True,
        borderless=True,
        size="sm",
        className="text-light mb-0",
        style={"backgroundColor": "transparent", "--bs-table-bg": "transparent", "color": "white"},
    )

    return dbc.Col([
        html.Div([
            html.Div([
                html.H5(chain_label, className="mb-0 fw-semibold", style={"color": color}),
                html.Span(
                    f"Tokens: {len(df_chain)}  |  Vol: {_fmt_usd(total_vol)}  |  Liq: {_fmt_usd(total_liq)}",
                    className="text-muted small",
                ),
            ], className="d-flex justify-content-between align-items-center mb-2"),
            html.Div(table, style={"height": "420px", "overflowY": "auto"}),
        ], style=CARD_STYLE)
    ], md=6)


# -------------------------------------------------
# CALLBACK
# -------------------------------------------------
@callback(
    Output(f"{DASH_ID_TAG}-metrics-update", "children"),
    Output(f"{DASH_ID_TAG}-mini-charts", "children"),
    Output(f"{DASH_ID_TAG}-chain-grid", "children"),
    Input(f"{DASH_ID_TAG}-refresh", "n_intervals"),
    Input(f"{DASH_ID_TAG}-top-n", "value"),
    Input(f"{DASH_ID_TAG}-sort-by", "value"),
)
def load_okx_dex_data(_, top_n, sort_by):
    query = f"""
        WITH latest_ts AS (
            SELECT MAX(timestamp) AS ts FROM {TABLE}
        )
        SELECT t.*
        FROM {TABLE} t
        JOIN latest_ts l ON t.timestamp = l.ts
    """
    with sql_engine.connect() as conn:
        df = pd.read_sql(query, conn)

    if df.empty:
        return "No data in bronze.okx_dex_tokens", [], []

    df.columns = [c.lower() for c in df.columns]
    num_cols = ["price", "market_cap", "liquidity", "volume", "holders", "change", "top10_hold_percent", "txs"]
    for c in num_cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df["first_trade_time"] = pd.to_datetime(df["first_trade_time"], utc=True, errors="coerce")
    df = df.drop_duplicates(subset=["chain_index", "token_address"], keep="first").copy()

    df["vol_mcap"] = np.where(df["market_cap"] > 0, df["volume"] / df["market_cap"], np.nan)
    ref_ts = df["timestamp"].max()

    # -------------------------------------------------
    # MINI CHARTS (1x3)
    # -------------------------------------------------
    mini_charts = []

    # 1. Total 24h Volume by Chain
    vol_by_chain = df.groupby("chain_name", as_index=False)["volume"].sum().sort_values("volume", ascending=False)
    fig1 = px.bar(vol_by_chain, x="chain_name", y="volume", color="chain_name", color_discrete_map=CHAIN_COLORS)
    fig1.update_layout(showlegend=False, xaxis_title=None, yaxis_title="24h Vol ($)")
    mini_charts.append(make_chart_card("24h Volume by Chain", fig1))

    # 2. Liquidity vs Market Cap (log-log)
    lm = df[(df["liquidity"] > 0) & (df["market_cap"] > 0)]
    fig2 = px.scatter(
        lm, x="market_cap", y="liquidity", color="chain_name",
        hover_name="symbol", hover_data={"volume": ":,.0f", "change": ":.1f"},
        log_x=True, log_y=True, color_discrete_map=CHAIN_COLORS,
    )
    fig2.update_layout(legend_title_text="", xaxis_title="MCap ($)", yaxis_title="Liquidity ($)")
    mini_charts.append(make_chart_card("Market Cap vs Liquidity", fig2))

    # 3. Top 12 Vol / MCap Velocity
    top_vel = df.dropna(subset=["vol_mcap"]).sort_values("vol_mcap", ascending=False).head(12).copy()
    top_vel["label"] = top_vel["symbol"].str[:10] + " (" + top_vel["chain_name"].str[:3].str.upper() + ")"
    fig3 = px.bar(top_vel, x="label", y="vol_mcap", color="chain_name", color_discrete_map=CHAIN_COLORS)
    fig3.update_xaxes(tickangle=-25)
    fig3.update_layout(showlegend=False, xaxis_title=None, yaxis_title="Vol / MCap")
    mini_charts.append(make_chart_card("Top Turnover Velocity (Vol / MCap)", fig3))

    # -------------------------------------------------
    # 2x2 CHAIN TABLES
    # -------------------------------------------------
    sort_col = sort_by if sort_by in df.columns else "volume"
    chain_cards = []
    for chain_key, chain_label in CHAIN_ORDER:
        sub = df[df["chain_name"] == chain_key].sort_values(sort_col, ascending=False, na_position="last")
        chain_cards.append(build_chain_table_card(chain_key, chain_label, sub, ref_ts, int(top_n or 25)))

    stamp = ref_ts.strftime("%Y-%m-%d %H:%M UTC") if pd.notna(ref_ts) else "n/a"
    status_txt = f"Snapshot → {stamp}  |  {len(df)} tokens  |  Total 24h Vol: {_fmt_usd(df['volume'].sum())}"

    return status_txt, mini_charts, chain_cards

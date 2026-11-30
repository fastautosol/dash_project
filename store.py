import os
import dash
import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import dash_bootstrap_components as dbc
from dash import html, dcc, Input, Output, State, callback
from flask import jsonify
from fastapi import FastAPI
from a2wsgi import WSGIMiddleware

# ----- 1. APP & HEALTHCHECK SETUP -----
app = dash.Dash(__name__, external_stylesheets=[dbc.themes.DARKLY, dbc.icons.FONT_AWESOME], title="FastAutoSol Store | Data & AI Templates",
    meta_tags=[{"name": "viewport", "content": "width=device-width, initial-scale=1"}])


# ----- 2. STYLES (Lufthansa Glassmorphism Theme) -----
PAGE_STYLE = {"background": "linear-gradient(135deg, #0b0d1e 0%, #141736 55%, #0d1026 100%)", "minHeight": "100vh", "padding": "24px 12px 48px 12px"}

CARD_STYLE = {
    "background": "rgba(255, 255, 255, 0.03)",
    "backdropFilter": "blur(10px)",
    "WebkitBackdropFilter": "blur(10px)",
    "borderRadius": "15px",
    "border": "1px solid rgba(255, 255, 255, 0.1)",
    "padding": "18px",
    "width": "100%",
    "height": "100%",
    "display": "flex",
    "flexDirection": "column",
    "justifyContent": "space-between",
}

BADGE_STYLE = {
    "backgroundColor": "rgba(245, 158, 11, 0.12)",
    "color": "#f59e0b",
    "border": "1px solid rgba(245, 158, 11, 0.35)",
    "fontWeight": "500",
    "fontSize": "11px",
    "padding": "4px 8px",
    "borderRadius": "8px",
    "marginRight": "6px",
}

# ----- 3. PRODUCT CATALOG DATA -----
PRODUCTS = [
    {
        "id": "shopify-etl",
        "category": "data",
        "category_label": "Data & ETL",
        "icon": "fa-solid fa-cart-shopping",
        "title": "Shopify Adatletöltő & Dashboard",
        "subtitle": "Inkrementális dlt ETL pipeline + PostgreSQL séma + Dash KPI felület",
        "price": "$59",
        "billing": "egyszeri licenc",
        "stack": ["Python", "dlt", "PostgreSQL", "Dash", "Docker"],
        "checkout_url": os.getenv("SHOPIFY_LINK_SHOPIFY_ETL", "https://checkout.fastautosol.com"),
        "demo_url": "https://demo.fastautosol.com",
        "highlights": [
            "Automata Shopify Admin API adatbetöltés (orders, products, customers)",
            "Előre modellezett PostgreSQL silver táblák és napi aggregációk",
            "Testreszabható Dash analitikai felület bevétel és kosárérték követéshez",
            "Kulcsrakész Dockerfile + docker-compose.yml konfiguráció",
        ],
        "package_contents": [
            "pipelines/shopify_dlt_pipeline.py (inkrementális cursor kezeléssel)",
            "sql/init_shopify_silver.sql (táblasémák és indexek)",
            "app/shopify_dashboard.py (interaktív Dash vizualizáció)",
            "docker-compose.yml + .env.example + README.md",
        ],
        "delivery": "Azonnali ZIP letöltés (GitHub repo meghívóval)",
        "deploy_time": "~10 perc",
    },
    {
        "id": "n8n-rag",
        "category": "ai",
        "category_label": "AI & RAG",
        "icon": "fa-solid fa-brain",
        "title": "n8n RAG Feldolgozó",
        "subtitle": "Hash-alapú inkrementális dokumentum & webshop vektorizáló pipeline",
        "price": "$49",
        "billing": "egyszeri licenc",
        "stack": ["n8n", "pgvector", "PostgreSQL", "Mistral / OpenAI"],
        "checkout_url": os.getenv("SHOPIFY_LINK_N8N_RAG", "https://checkout.fastautosol.com"),
        "demo_url": None,
        "highlights": [
            "SHA-256 tartalom-hash ellenőrzés: csak a változott rekordokat embeddeli újra",
            "Nincs felesleges API kredit égetés és duplikált vektor az adatbázisban",
            "Külön Ingestion (betöltő) és Query Agent (válaszadó) n8n workflow JSON",
            "Kész PostgreSQL pgvector kiterjesztés és táblastruktúra SQL szkript",
        ],
        "package_contents": [
            "workflows/01_incremental_rag_ingestion.json",
            "workflows/02_rag_query_agent.json",
            "sql/init_pgvector_schema.sql (vector + hash audit táblák)",
            "README.md (lépésről lépésre importálási útmutató)",
        ],
        "delivery": "Azonnali ZIP letöltés (JSON + SQL + Docs)",
        "deploy_time": "~10 perc",
    },
    {
        "id": "bybit-charts",
        "category": "crypto",
        "category_label": "Crypto & Quant",
        "icon": "fa-solid fa-chart-line",
        "title": "Bybit Charts Sablon",
        "subtitle": "12-chartos multi-timeframe kripto screener Lightweight-Charts motorral",
        "price": "$69",
        "billing": "egyszeri forráskód",
        "stack": ["ccxt", "Dash", "Lightweight-Charts", "Python"],
        "checkout_url": os.getenv("SHOPIFY_LINK_BYBIT_CHARTS", "https://checkout.fastautosol.com"),
        "demo_url": "https://demo.fastautosol.com",
        "highlights": [
            "12 kriptópár egyidejű megjelenítése egyetlen átlátható képernyőn",
            "Azonnal kapcsolható indikátorok: SMA50, EMA50, BB50, DC50, VWAP, Volume Δ",
            "ccxt alapú adatmotor: könnyen átállítható Bybit, Binance vagy OKX tőzsdére",
            "Kiváltja a havi $30–$60-os többchartos kereskedési előfizetéseket",
        ],
        "package_contents": [
            "app/bybit_multi_charts.py (Dash + Lightweight-Charts komponensek)",
            "services/ccxt_market_feed.py (OHLCV és indikátor számítás)",
            "Dockerfile + docker-compose.yml + requirements.txt",
            "README.md (szimbólumlista és tőzsde testreszabása)",
        ],
        "delivery": "Azonnali ZIP letöltés (vagy havi hosted hozzáférés)",
        "deploy_time": "~5 perc",
    },
]


# ----- 4. MINI PREVIEW CHARTS (Lufthansa Card Style) -----
def build_preview_figure(product_id: str) -> go.Figure:
    np.random.seed(42)
    if product_id == "shopify-etl":
        days = pd.date_range("2026-11-01", periods=14, freq="D")
        revenue = [1420, 1680, 1510, 1890, 2240, 2610, 2390, 2150, 2480, 2790, 3120, 2980, 3450, 3820]
        fig = px.bar(x=days, y=revenue, template="plotly_dark")
        fig.update_traces(marker_color="#f59e0b", opacity=0.85)
    elif product_id == "n8n-rag":
        runs = ["Run 1", "Run 2", "Run 3", "Run 4", "Run 5", "Run 6"]
        fig = go.Figure(
            data=[
                go.Bar(name="Teljes újraindexelés", x=runs, y=[1200, 1205, 1210, 1212, 1220, 1225], marker_color="rgba(148, 163, 184, 0.35)"),
                go.Bar(name="Hash szűrt (új/módosult)", x=runs, y=[1200, 18, 12, 25, 9, 14], marker_color="#10b981"),
            ]
        )
        fig.update_layout(barmode="overlay", template="plotly_dark", showlegend=False)
    else:
        idx = pd.date_range("2026-11-30 06:00", periods=30, freq="15min")
        base = 94500 + np.cumsum(np.random.normal(15, 140, size=len(idx)))
        open_p = base
        close_p = base + np.random.normal(10, 95, size=len(idx))
        high_p = np.maximum(open_p, close_p) + np.abs(np.random.normal(40, 30, size=len(idx)))
        low_p = np.minimum(open_p, close_p) - np.abs(np.random.normal(40, 30, size=len(idx)))
        ema = pd.Series(close_p).ewm(span=8).mean()
        fig = go.Figure(
            data=[
                go.Candlestick(
                    x=idx,
                    open=open_p,
                    high=high_p,
                    low=low_p,
                    close=close_p,
                    increasing_line_color="#10b981",
                    decreasing_line_color="#ef4444",
                    showlegend=False,
                ),
                go.Scatter(x=idx, y=ema, mode="lines", line=dict(color="#f59e0b", width=1.6), showlegend=False),
            ]
        )
        fig.update_layout(template="plotly_dark", xaxis_rangeslider_visible=False)

    fig.update_layout(
        height=155,
        margin=dict(l=8, r=8, t=8, b=8),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#cbd5e1", size=10),
        xaxis=dict(showgrid=False, title=None),
        yaxis=dict(showgrid=True, gridcolor="rgba(255,255,255,0.06)", title=None),
    )
    return fig


def render_product_card(product: dict) -> dbc.Col:
    badges = [html.Span(tech, style=BADGE_STYLE) for tech in product["stack"]]
    highlights = [
        html.Li(
            [html.I(className="fa-solid fa-check text-warning me-2"), item],
            className="text-light small mb-2",
            style={"listStyleType": "none"},
        )
        for item in product["highlights"]
    ]

    buttons = [
        dbc.Button(
            [html.I(className="fa-solid fa-bag-shopping me-2"), f"Vásárlás • {product['price']}"],
            href=product["checkout_url"],
            target="_blank",
            color="warning",
            className="fw-semibold text-dark flex-grow-1",
            size="sm",
        ),
        dbc.Button(
            [html.I(className="fa-solid fa-circle-info me-1"), "Részletek"],
            id={"type": "product-detail-btn", "index": product["id"]},
            outline=True,
            color="light",
            size="sm",
        ),
    ]
    if product.get("demo_url"):
        buttons.append(
            dbc.Button(
                [html.I(className="fa-solid fa-arrow-up-right-from-square me-1"), "Demó"],
                href=product["demo_url"],
                target="_blank",
                outline=True,
                color="info",
                size="sm",
            )
        )

    return dbc.Col(
        html.Div(
            [
                # Top block
                html.Div(
                    [
                        html.Div(
                            [
                                html.Span(
                                    [html.I(className=f"{product['icon']} me-2"), product["category_label"]],
                                    className="small fw-semibold",
                                    style={"color": "#f59e0b"},
                                ),
                                html.Span(
                                    f"{product['price']} / {product['billing']}",
                                    className="badge bg-dark border border-secondary text-light",
                                ),
                            ],
                            className="d-flex justify-content-between align-items-center mb-2",
                        ),
                        html.H5(product["title"], className="text-light fw-bold mb-1"),
                        html.P(product["subtitle"], className="text-muted small mb-2"),
                        html.Div(badges, className="mb-3 d-flex flex-wrap gap-1"),
                        html.Div(
                            dcc.Graph(
                                figure=build_preview_figure(product["id"]),
                                config={"displayModeBar": False},
                                style={"height": "155px"},
                            ),
                            style={
                                "background": "rgba(0, 0, 0, 0.22)",
                                "borderRadius": "10px",
                                "border": "1px solid rgba(255, 255, 255, 0.06)",
                                "marginBottom": "14px",
                            },
                        ),
                        html.Ul(highlights, className="ps-0 mb-3"),
                    ]
                ),
                # Bottom CTA block
                html.Div(
                    [
                        html.Hr(style={"borderColor": "rgba(255,255,255,0.1)", "margin": "10px 0"}),
                        html.Div(buttons, className="d-flex gap-2 flex-wrap"),
                    ]
                ),
            ],
            style=CARD_STYLE,
        ),
        md=4,
    )


# ----- 5. LAYOUT -----
comparison_df = pd.DataFrame(
    [
        {
            "Termék": p["title"],
            "Kategória": p["category_label"],
            "Technológiai Stack": ", ".join(p["stack"]),
            "Telepítési idő": p["deploy_time"],
            "Kiszolgálás": p["delivery"],
            "Ár": f"{p['price']} ({p['billing']})",
        }
        for p in PRODUCTS
    ]
)

app.layout = html.Div(
    dbc.Container(
        [
            # Header
            dbc.Row(
                [
                    dbc.Col(
                        [
                            html.Div(
                                [
                                    html.Span(
                                        "FASTAUTOSOL.COM",
                                        className="small fw-bold tracking-wider",
                                        style={"color": "#f59e0b", "letterSpacing": "1.5px"},
                                    ),
                                    html.H2("FastAutoSol Digital Store", className="text-light fw-bold mb-1"),
                                    html.P(
                                        "Kulcsrakész self-hosted adatbetöltők, n8n AI workflow-k és kereskedési dashboard sablonok.",
                                        className="text-muted small mb-0",
                                    ),
                                ]
                            )
                        ],
                        md=7,
                    ),
                    dbc.Col(
                        [
                            html.Div(
                                [
                                    dbc.RadioItems(
                                        id="store-category-filter",
                                        options=[
                                            {"label": "Összes (3)", "value": "all"},
                                            {"label": "Data & ETL", "value": "data"},
                                            {"label": "AI & RAG", "value": "ai"},
                                            {"label": "Crypto & Quant", "value": "crypto"},
                                        ],
                                        value="all",
                                        inline=True,
                                        className="btn-group",
                                        inputClassName="btn-check",
                                        labelClassName="btn btn-outline-warning btn-sm",
                                        labelCheckedClassName="active text-dark fw-semibold",
                                    ),
                                ],
                                className="d-flex justify-content-md-end align-items-center h-100 mt-3 mt-md-0",
                            )
                        ],
                        md=5,
                    ),
                ],
                className="mb-4 align-items-center",
            ),
            # 3 Product Cards Grid
            dbc.Row(id="store-product-grid", className="g-3 mb-4"),
            # Bottom Comparison Table (Lufthansa Log Panel Style)
            html.Div(
                [
                    html.Div(
                        [
                            html.H5(
                                "Csomagok Összehasonlítása & Technikai Áttekintés",
                                className="mb-0",
                                style={"color": "#f59e0b", "fontWeight": "500"},
                            ),
                            html.Span(
                                "Minden csomag Docker-kompatibilis és saját VPS-en futtatható havidíj nélkül.",
                                className="text-muted small",
                            ),
                        ],
                        className="d-flex justify-content-between align-items-center flex-wrap mb-3",
                    ),
                    dbc.Table.from_dataframe(
                        comparison_df,
                        striped=False,
                        hover=True,
                        responsive=True,
                        borderless=True,
                        className="text-light small m-0",
                        style={
                            "backgroundColor": "transparent",
                            "--bs-table-bg": "transparent",
                            "--bs-table-accent-bg": "transparent",
                            "color": "white",
                        },
                    ),
                ],
                style=CARD_STYLE,
            ),
            # Product Details Modal
            dbc.Modal(
                [
                    dbc.ModalHeader(
                        dbc.ModalTitle(id="modal-product-title", className="text-warning fw-bold"),
                        close_button=True,
                        style={"backgroundColor": "#131633", "borderBottom": "1px solid rgba(255,255,255,0.1)"},
                    ),
                    dbc.ModalBody(
                        id="modal-product-body",
                        style={"backgroundColor": "#131633", "color": "#f8fafc"},
                    ),
                    dbc.ModalFooter(
                        [
                            dbc.Button(
                                [html.I(className="fa-solid fa-bag-shopping me-2"), "Tovább a Shopify fizetéshez"],
                                id="modal-checkout-btn",
                                href="https://checkout.fastautosol.com",
                                target="_blank",
                                color="warning",
                                className="fw-semibold text-dark",
                            ),
                        ],
                        style={"backgroundColor": "#131633", "borderTop": "1px solid rgba(255,255,255,0.1)"},
                    ),
                ],
                id="product-detail-modal",
                size="lg",
                centered=True,
            ),
        ],
        fluid=True,
        style={"maxWidth": "1440px"},
    ),
    style=PAGE_STYLE,
)


# ----- 6. CALLBACKS -----
@callback(
    Output("store-product-grid", "children"),
    Input("store-category-filter", "value"),
)
def filter_products(selected_category: str):
    if not selected_category or selected_category == "all":
        filtered = PRODUCTS
    else:
        filtered = [p for p in PRODUCTS if p["category"] == selected_category]
    return [render_product_card(p) for p in filtered]


@callback(
    Output("product-detail-modal", "is_open"),
    Output("modal-product-title", "children"),
    Output("modal-product-body", "children"),
    Output("modal-checkout-btn", "href"),
    Input({"type": "product-detail-btn", "index": dash.ALL}, "n_clicks"),
    State("product-detail-modal", "is_open"),
    prevent_initial_call=True,
)
def open_product_modal(n_clicks_list, is_open):
    ctx = dash.callback_context
    if not ctx.triggered or not any(n_clicks_list):
        return is_open, dash.no_update, dash.no_update, dash.no_update

    triggered_id = ctx.triggered_id
    product_id = triggered_id["index"]
    product = next((p for p in PRODUCTS if p["id"] == product_id), None)
    if not product:
        return False, dash.no_update, dash.no_update, dash.no_update

    body = html.Div(
        [
            html.P(product["subtitle"], className="text-light mb-3"),
            html.H6("A letölthető csomag tartalma:", style={"color": "#f59e0b"}),
            html.Ul(
                [html.Li(html.Code(f, className="text-info"), className="mb-1") for f in product["package_contents"]],
                className="mb-3",
            ),
            html.H6("Főbb funkciók:", style={"color": "#f59e0b"}),
            html.Ul([html.Li(h, className="small text-light mb-1") for h in product["highlights"]], className="mb-3"),
            html.Div(
                [
                    html.Span(f"Ár: {product['price']} ({product['billing']})", className="me-3 fw-bold text-warning"),
                    html.Span(f"Telepítés: {product['deploy_time']}", className="text-muted small"),
                ]
            ),
        ]
    )

    return True, f"{product['title']} — Technikai részletek", body, product["checkout_url"]


server = FastAPI(title="FastAutoSol Store App")

@server.get("/health")
def health():
    return {"status": "ok"}

server.mount("/", WSGIMiddleware(app.server))

# 2026.12.13  12.00  — MEXC Crypto Screener & Lightweight Charts Dash Page
import os
import dash
from dash import html
import dash_bootstrap_components as dbc
from fastapi import FastAPI
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from a2wsgi import WSGIMiddleware

DEFAULT_PAGE = os.getenv("DEFAULT_PAGE", "/bybit")

# ----- 1. Initialize Dash -----
app = dash.Dash(
    __name__,
    use_pages=True,
    pages_folder="crypto_pages",
    assets_folder="crypto_assets",
    suppress_callback_exceptions=True,
    external_stylesheets=[
        dbc.themes.DARKLY,
        "https://cdnjs.cloudflare.com/ajax/libs/font-awesome/7.3.1/css/all.min.css",
    ],
    external_scripts=[
        "https://unpkg.com/lightweight-charts@5.2.1/dist/lightweight-charts.standalone.production.js"
    ],
)

# ----- 2. SIDEBAR & LAYOUT -----
SIDEBAR_STYLE = {
    "position": "fixed",
    "top": "15px",
    "left": "15px",
    "bottom": "15px",
    "width": "220px",
    "padding": "2rem 1rem",
    "background": "rgba(255, 255, 255, 0.1)",
    "backdrop-filter": "blur(15px)",
    "border-radius": "20px",
    "border": "1px solid rgba(255, 255, 255, 0.1)",
    "box-shadow": "0 8px 32px 0 rgba(0, 0, 0, 0.5)",
}

sidebar = html.Div(
    [
        html.H5("FASTAUTOSOL CRYPTO", className="text-center mb-4", style={"letterSpacing": "2px", "color": "ivory"}),
        html.Hr(style={"color": "rgba(255,255,255,0.3)"}),
        dbc.Nav(
            [
                dbc.NavLink(
                    [
                        html.Div(
                            [
                                html.I(className=f"{page.get('icon', 'fa-solid fa-chart-line')} me-2"),
                                html.Span(page["name"]),
                            ],
                            className="d-flex align-items-center",
                        )
                    ],
                    href=page["relative_path"],
                    active="exact",
                    className="mb-2 py-2 ps-2 rounded-3 text-light",
                )
                for page in sorted(dash.page_registry.values(), key=lambda p: p.get("order", 99))
            ],
            vertical=True,
            pills=True,
        ),
    ],
    style=SIDEBAR_STYLE,
)

app.layout = html.Div(
    [
        sidebar,
        html.Div(
            dash.page_container,
            style={
                "marginLeft": "250px",
                "padding": "2rem",
                "background": "linear-gradient(135deg, #0f0c29, #302b63, #24243e)",
                "minHeight": "100vh",
            },
        ),
    ]
)

# ----- 3. FastAPI server -----
server = FastAPI(title="FastAutoSol Crypto App")

# Ide jöhetnek majd a tőzsdei / webhook API routerek:
# server.include_router(crypto_webhook_api.router, prefix="/api/webhook", tags=["Webhook"])

from crypto_pages import mexc_crypto
server.include_router(mexc_crypto.router)

@server.get("/", include_in_schema=False)
def root_redirect():
    return RedirectResponse(url=DEFAULT_PAGE, status_code=307)

@server.get("/health")
def health():
    return {"status": "ok"}

# ----- 4. Mount assets & Dash -----
server.mount("/crypto_assets", StaticFiles(directory="crypto_assets"), name="crypto_assets")
server.mount("/", WSGIMiddleware(app.server))

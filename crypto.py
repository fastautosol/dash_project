# 2026.12.18 — FastAutoSol Unified Crypto & Stock Trading Dashboard
from __future__ import annotations

import base64
import os
import secrets
import threading
from concurrent.futures import ThreadPoolExecutor

import dash
import dash_bootstrap_components as dbc
import docker
from a2wsgi import WSGIMiddleware
from dash import Input, Output, callback, dcc, html
from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

DEFAULT_PAGE = os.getenv("DEFAULT_PAGE", "/bybit")
BOT_CONTAINERS = [
    x.strip()
    for x in os.getenv("BOT_CONTAINERS", "bybit-bot,mexc-bot,okx-bot").split(",")
    if x.strip()
]

# ----- 1. Initialize Dash -----
app = dash.Dash(
    __name__,
    use_pages=True,
    pages_folder="",
    assets_folder="crypto_assets",
    assets_ignore=r".*\.(py|pyc|pyo)$",
    suppress_callback_exceptions=True,
    external_stylesheets=[
        dbc.themes.DARKLY,
        "https://cdnjs.cloudflare.com/ajax/libs/font-awesome/7.3.1/css/all.min.css",
    ],
    external_scripts=[
        "https://unpkg.com/lightweight-charts@5.2.1/dist/lightweight-charts.standalone.production.js"
    ],
)

from crypto_pages import bybit_crypto, bybit_stocks, mexc_crypto, mexc_stocks, mexc_portfolio

_docker_lock = threading.Lock()
_docker_client: docker.DockerClient | None = None


def _get_docker_client() -> docker.DockerClient:
    global _docker_client
    with _docker_lock:
        if _docker_client is None:
            _docker_client = docker.from_env()
        return _docker_client


def _reset_docker_client() -> None:
    global _docker_client
    with _docker_lock:
        old, _docker_client = _docker_client, None
    if old is not None:
        try:
            old.close()
        except Exception:
            pass


def _calc_container_stats(name: str, container) -> dict:
    if container is None:
        return {"name": name, "status": "not found"}
    if container.status != "running":
        return {"name": name, "status": container.status}

    try:
        s = container.stats(stream=False)
        cpu_stats = s.get("cpu_stats") or {}
        precpu_stats = s.get("precpu_stats") or {}
        cpu_usage = cpu_stats.get("cpu_usage") or {}
        precpu_usage = precpu_stats.get("cpu_usage") or {}

        cpu_delta = (cpu_usage.get("total_usage") or 0) - (precpu_usage.get("total_usage") or 0)
        sys_delta = (cpu_stats.get("system_cpu_usage") or 0) - (precpu_stats.get("system_cpu_usage") or 0)
        cpus = cpu_stats.get("online_cpus") or len(cpu_usage.get("percpu_usage") or []) or 1
        cpu = round(cpu_delta / sys_delta * cpus * 100, 1) if (sys_delta > 0 and cpu_delta > 0) else 0.0

        mem = s.get("memory_stats") or {}
        mem_inner = mem.get("stats") or {}
        cache = mem_inner.get("inactive_file", mem_inner.get("total_inactive_file", 0)) or 0
        used = max((mem.get("usage") or 0) - cache, 0)
        limit = mem.get("limit") or 1
        return {"name": name, "status": "running", "cpu": cpu, "mem_pct": round(used / limit * 100, 1)}
    except Exception as e:
        print(f"[BOT-STATS] {name}: {type(e).__name__}: {e}", flush=True)
        return {"name": name, "status": "n/a"}


def _fetch_all_bot_stats() -> list[dict]:
    if not BOT_CONTAINERS:
        return []
    try:
        containers = _get_docker_client().containers.list(all=True)
    except Exception as e:
        print(f"[BOT-STATS] docker list: {type(e).__name__}: {e}", flush=True)
        _reset_docker_client()
        return [{"name": name, "status": "n/a"} for name in BOT_CONTAINERS]

    matched = [
        (name, next((c for c in containers if c.name.startswith(name)), None))
        for name in BOT_CONTAINERS
    ]
    with ThreadPoolExecutor(max_workers=len(matched)) as ex:
        return list(ex.map(lambda pair: _calc_container_stats(*pair), matched))


# ----- 2. SIDEBAR & LAYOUT -----
SIDEBAR_STYLE = {
    "position": "fixed",
    "top": "10px",
    "left": "10px",
    "bottom": "10px",
    "width": "200px",
    "padding": "2rem 1rem",
    "background": "rgba(255, 255, 255, 0.1)",
    "backdropFilter": "blur(15px)",
    "borderRadius": "20px",
    "border": "1px solid rgba(255, 255, 255, 0.1)",
    "boxShadow": "0 8px 32px 0 rgba(0, 0, 0, 0.5)",
    "display": "flex",
    "flexDirection": "column",
}

sidebar = html.Div(
    [
        html.H5(
            "FASTAUTOSOL CRYPTO/STOCK TRADING",
            className="text-center mb-4",
            style={"letterSpacing": "2px", "color": "ivory"},
        ),
        html.Hr(style={"color": "rgba(255,255,255,0.3)"}),
        dbc.Nav(
            [
                dbc.NavLink(
                    html.Div(
                        [
                            html.I(className=f"{page.get('icon', 'fa-solid fa-chart-line')} me-2"),
                            html.Span(page["name"]),
                        ],
                        className="d-flex align-items-center",
                    ),
                    href=page["relative_path"],
                    active="exact",
                    className="mb-2 py-2 ps-2 rounded-3 text-light",
                )
                for page in sorted(dash.page_registry.values(), key=lambda p: p.get("order", 99))
            ],
            vertical=True,
            pills=True,
        ),
        html.Div(
            [
                html.Hr(style={"color": "rgba(255,255,255,0.3)"}),
                html.Div("BOTS", className="small text-muted mb-2", style={"letterSpacing": "2px"}),
                html.Div(id="bot-stats"),
                dcc.Interval(id="bot-stats-interval", interval=30_000, n_intervals=0),
            ],
            style={"marginTop": "auto"},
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
                "marginLeft": "220px",
                "padding": "2rem",
                "background": "linear-gradient(135deg, #0f0c29, #302b63, #24243e)",
                "minHeight": "100vh",
            },
        ),
    ]
)


@callback(Output("bot-stats", "children"), Input("bot-stats-interval", "n_intervals"))
def render_bot_stats(_):
    rows = _fetch_all_bot_stats()
    items = []
    for r in rows:
        label = r["name"].replace("-bot", "").upper()
        if r["status"] != "running":
            items.append(
                html.Div(
                    [html.Span("● ", className="text-danger"), html.Span(f"{label}: {r['status']}", className="small text-light")],
                    className="mb-2",
                )
            )
            continue
        color = "danger" if r["mem_pct"] >= 90 else "warning" if r["mem_pct"] >= 75 else "success"
        items.append(
            html.Div(
                [
                    html.Div([html.Span("● ", className=f"text-{color}"), html.Span(label, className="small fw-bold text-light")]),
                    html.Div(f"CPU {r['cpu']}% · MEM {r['mem_pct']}%", className="small text-muted"),
                ],
                className="mb-2",
            )
        )
    return items


# ----- 3. FastAPI server -----
server = FastAPI(title="FastAutoSol Crypto App")

AUTH_USER = os.getenv("DASH_AUTH_USER", "dash_admin")
AUTH_PASS = os.getenv("DASH_AUTH_PASS", "dash_pass")
ALERTS_API_TOKEN = os.getenv("ALERTS_API_TOKEN", "").strip()

EXEMPT_PATHS = {"/health", "/webhook"}
EXEMPT_PREFIXES = ("/webhook/", "/api/alerts/") if ALERTS_API_TOKEN else ("/webhook/",)


@server.middleware("http")
async def basic_auth_middleware(request: Request, call_next):
    path = request.url.path
    if path in EXEMPT_PATHS or path.startswith(EXEMPT_PREFIXES):
        return await call_next(request)

    if not AUTH_USER or not AUTH_PASS:
        return PlainTextResponse("Auth not configured", status_code=503)

    auth_header = request.headers.get("Authorization", "")
    scheme, _, token = auth_header.partition(" ")
    authenticated = False
    if scheme.lower() == "basic" and token:
        try:
            decoded = base64.b64decode(token, validate=True).decode("utf-8")
            user, sep, password = decoded.partition(":")
        except (ValueError, UnicodeDecodeError):
            user, sep, password = "", "", ""

        user_ok = secrets.compare_digest(user.encode("utf-8"), AUTH_USER.encode("utf-8"))
        pass_ok = secrets.compare_digest(password.encode("utf-8"), AUTH_PASS.encode("utf-8"))
        authenticated = bool(sep and user_ok and pass_ok)

    if not authenticated:
        return PlainTextResponse("Unauthorized", status_code=401, headers={"WWW-Authenticate": 'Basic realm="crypto"'})

    if path.startswith(("/assets/", "/crypto_assets/")) and (
        path.endswith((".py", ".pyc", ".pyo")) or "/__pycache__/" in path
    ):
        return PlainTextResponse("Not found", status_code=404)

    return await call_next(request)


from crypto_assets.core.alert_routes import router as alerts_router

server.include_router(alerts_router)


@server.get("/health")
def health():
    return {"status": "ok"}


if not any(p.get("path") == "/" for p in dash.page_registry.values()):
    @server.get("/", include_in_schema=False)
    def root_redirect():
        return RedirectResponse(url=DEFAULT_PAGE, status_code=302)


# ----- 4. Mount assets & Dash -----
server.mount("/crypto_assets", StaticFiles(directory="crypto_assets"), name="crypto_assets")
server.mount("/", WSGIMiddleware(app.server))

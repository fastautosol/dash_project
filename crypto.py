# 2027.01.02  11.00 — MEXC/Bybit Crypto Screener & Lightweight Charts Dash App (B2 Alert Scheduler + AutoTrade)
import asyncio
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, suppress
import logging
import os
import secrets

import dash
from dash import Input, Output, callback, dcc, html
import dash_bootstrap_components as dbc
import docker
from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse
from fastapi.staticfiles import StaticFiles
from a2wsgi import WSGIMiddleware

from crypto_assets.exchange_alerts import BYBIT_CRYPTO_ALERT, BYBIT_TRADFI_ALERT, MEXC_CRYPTO_ALERT, MEXC_TRADFI_ALERT
from crypto_assets.exchange_autotrade import BYBIT_BTC_AUTOTRADE, BYBIT_ETH_AUTOTRADE

DEFAULT_PAGE = os.getenv("DEFAULT_PAGE", "/bybit")

ALERT_SCHEDULER_ENABLED = 1
ALERT_ENABLE_MEXC_CRYPTO = 1
ALERT_ENABLE_MEXC_TRADFI = 1
ALERT_ENABLE_BYBIT_CRYPTO = 1
ALERT_ENABLE_BYBIT_TRADFI = 1
ALERT_MEXC_CRYPTO_INTERVAL_SEC = 30
ALERT_MEXC_TRADFI_INTERVAL_SEC = 60
ALERT_BYBIT_CRYPTO_INTERVAL_SEC = 30
ALERT_BYBIT_TRADFI_INTERVAL_SEC = 60

AUTOTRADE_SCHEDULER_ENABLED = 1
AUTOTRADE_ENABLE_BYBIT_BTC = 1
AUTOTRADE_ENABLE_BYBIT_ETH = 1
AUTOTRADE_BYBIT_BTC_INTERVAL_SEC = int(os.getenv("AUTOTRADE_BYBIT_BTC_INTERVAL_SEC", "15"))
AUTOTRADE_BYBIT_ETH_INTERVAL_SEC = int(os.getenv("AUTOTRADE_BYBIT_ETH_INTERVAL_SEC", "15"))

if not logging.getLogger().handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

scheduler_log = logging.getLogger("alert_scheduler")
#logging.getLogger("bybit_trading").setLevel(logging.WARNING) Bybit Trading mute
#logging.getLogger("mexc_trading").setLevel(logging.WARNING)  Mexc Trading mute

# ----- 1. Initialize Dash -----
app = dash.Dash(__name__, use_pages=True, pages_folder="crypto_pages", assets_folder="crypto_assets", suppress_callback_exceptions=True,
    external_stylesheets=[dbc.themes.DARKLY, "https://cdnjs.cloudflare.com/ajax/libs/font-awesome/7.3.1/css/all.min.css"],
    external_scripts=["https://unpkg.com/lightweight-charts@5.2.1/dist/lightweight-charts.standalone.production.js"])

BOT_CONTAINERS = ["bybit-bot", "mexc-bot", "okx-bot"]


def _bot_stats(name: str) -> dict:
    try:
        client = docker.from_env()
        matches = [c for c in client.containers.list(all=True) if c.name.startswith(name)]
        if not matches:
            return {"name": name, "status": "not found"}
        c = matches[0]
        if c.status != "running":
            return {"name": name, "status": c.status}

        s = c.stats(stream=False)
        cpu_delta = s["cpu_stats"]["cpu_usage"]["total_usage"] - s["precpu_stats"]["cpu_usage"]["total_usage"]
        sys_delta = s["cpu_stats"]["system_cpu_usage"] - s["precpu_stats"]["system_cpu_usage"]
        cpus = s["cpu_stats"].get("online_cpus", 1)
        cpu = round(cpu_delta / sys_delta * cpus * 100, 1) if sys_delta > 0 else 0.0
        mem = s["memory_stats"]
        cache = (mem.get("stats") or {}).get("inactive_file", (mem.get("stats") or {}).get("total_inactive_file", 0))
        used = max(mem.get("usage", 0) - cache, 0)
        limit = mem.get("limit", 1)
        return {"name": name, "status": "running", "cpu": cpu, "mem_pct": round(used / limit * 100, 1)}
    except Exception as e:
        print(f"[BOT-STATS] {name}: {type(e).__name__}: {e}", flush=True)
        return {"name": name, "status": "n/a"}


# ----- 2. SIDEBAR & LAYOUT -----
SIDEBAR_STYLE = {
    "position": "fixed",
    "top": "10px",
    "left": "10px",
    "bottom": "10px",
    "width": "200px",
    "padding": "2rem 1rem",
    "background": "rgba(255, 255, 255, 0.1)",
    "backdrop-filter": "blur(15px)",
    "border-radius": "20px",
    "border": "1px solid rgba(255, 255, 255, 0.1)",
    "box-shadow": "0 8px 32px 0 rgba(0, 0, 0, 0.5)",
    "display": "flex",
    "flexDirection": "column",
}

sidebar = html.Div(
    [
        html.H5("FASTAUTOSOL CRYPTO/STOCK TRADING", className="text-center mb-4", style={"letterSpacing": "2px", "color": "ivory"}),
        html.Hr(style={"color": "rgba(255,255,255,0.3)"}),
        dbc.Nav(
            [
                dbc.NavLink(
                    [
                    html.Div(
                        [html.I(className=f"{page.get('icon', 'fa-solid fa-chart-line')} me-2"), html.Span(page["name"])], className="d-flex align-items-center",
                    )
                    ], href=page["relative_path"], active="exact", className="mb-2 py-2 ps-2 rounded-3 text-light",
                )
                for page in sorted(dash.page_registry.values(), key=lambda p: p.get("order", 99))
            ], vertical=True, pills=True,
        ),
        html.Div(
            [
                html.Hr(style={"color": "rgba(255,255,255,0.3)"}),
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
     html.Div( dash.page_container, style={"marginLeft": "220px", "padding": "1rem", "background": "linear-gradient(135deg, #0f0c29, #302b63, #24243e)", "minHeight": "100vh"}),
    ]
)


@callback(Output("bot-stats", "children"), Input("bot-stats-interval", "n_intervals"))
def render_bot_stats(_):
    with ThreadPoolExecutor(max_workers=len(BOT_CONTAINERS)) as ex:
        rows = list(ex.map(_bot_stats, BOT_CONTAINERS))

    items = []
    for r in rows:
        label = r["name"].replace("-bot", "").upper()
        if r["status"] != "running":
            items.append(html.Div([html.Span("● ", className="text-danger"), html.Span(f"{label}: {r['status']}", className="small text-light")], className="mb-2"))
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


# ----- 3. Background Alert Scheduler (B2) & AutoTrade -----
async def _alert_loop(name: str, engine, interval_sec: int, initial_delay: float) -> None:
    scheduler_log.info("[SCHEDULER] %s started (every %ds, delay %.0fs)", name, interval_sec, initial_delay)
    await asyncio.sleep(initial_delay)
    while True:
        try:
            res = await asyncio.to_thread(engine.evaluate_sha_breakout_alerts)
            if res.get("triggered", 0) > 0:
                scheduler_log.info(
                    "[SCHEDULER] %s triggered %d (eval=%d, cand=%d)",
                    name, res["triggered"], res.get("evaluated", 0), res.get("candidates", 0),
                )
        except asyncio.CancelledError:
            scheduler_log.info("[SCHEDULER] %s stopped", name)
            raise
        except Exception as exc:
            scheduler_log.exception("[SCHEDULER] %s error: %s", name, exc)
        await asyncio.sleep(interval_sec)


async def _autotrade_loop(name: str, engine, interval_sec: int, initial_delay: float) -> None:
    scheduler_log.info("[AUTOTRADE] %s started (every %ds, delay %.0fs, mode=%s)", name, interval_sec, initial_delay, engine.cfg.mode)
    await asyncio.sleep(initial_delay)
    while True:
        try:
            res = await asyncio.to_thread(engine.step)
            if not res.get("ok"):
                scheduler_log.warning("[AUTOTRADE] %s failed: %s", name, res)
            elif res.get("action") == "opened" or res.get("events"):
                scheduler_log.info("[AUTOTRADE] %s %s", name, res)
        except asyncio.CancelledError:
            scheduler_log.info("[AUTOTRADE] %s stopped", name)
            raise
        except Exception as exc:
            scheduler_log.exception("[AUTOTRADE] %s error: %s", name, exc)
        await asyncio.sleep(interval_sec)


@asynccontextmanager
async def lifespan(_: FastAPI):
    tasks: list[asyncio.Task] = []
    if ALERT_SCHEDULER_ENABLED:
        if ALERT_ENABLE_MEXC_CRYPTO:
            tasks.append(asyncio.create_task(_alert_loop("MEXC_CRYPTO", MEXC_CRYPTO_ALERT, ALERT_MEXC_CRYPTO_INTERVAL_SEC, 5.0)))
        if ALERT_ENABLE_MEXC_TRADFI:
            tasks.append(asyncio.create_task(_alert_loop("MEXC_TRADFI", MEXC_TRADFI_ALERT, ALERT_MEXC_TRADFI_INTERVAL_SEC, 10.0)))
        if ALERT_ENABLE_BYBIT_CRYPTO:
            tasks.append(asyncio.create_task(_alert_loop("BYBIT_CRYPTO", BYBIT_CRYPTO_ALERT, ALERT_BYBIT_CRYPTO_INTERVAL_SEC, 15.0)))
        if ALERT_ENABLE_BYBIT_TRADFI:
            tasks.append(asyncio.create_task(_alert_loop("BYBIT_TRADFI", BYBIT_TRADFI_ALERT, ALERT_BYBIT_TRADFI_INTERVAL_SEC, 25.0)))

    if AUTOTRADE_SCHEDULER_ENABLED:
        if AUTOTRADE_ENABLE_BYBIT_BTC and BYBIT_BTC_AUTOTRADE.cfg.enabled:
            tasks.append(asyncio.create_task(_autotrade_loop("BYBIT_BTC", BYBIT_BTC_AUTOTRADE, AUTOTRADE_BYBIT_BTC_INTERVAL_SEC, 20.0)))
        if AUTOTRADE_ENABLE_BYBIT_ETH and BYBIT_ETH_AUTOTRADE.cfg.enabled:
            tasks.append(asyncio.create_task(_autotrade_loop("BYBIT_ETH", BYBIT_ETH_AUTOTRADE, AUTOTRADE_BYBIT_ETH_INTERVAL_SEC, 28.0)))
     
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()
        for t in tasks:
            with suppress(asyncio.CancelledError):
                await t


# ----- 4. FastAPI server -----
server = FastAPI(title="FastAutoSol Crypto App", lifespan=lifespan)

AUTH_USER = os.getenv("DASH_AUTH_USER", "dash_admin")
AUTH_PASS = os.getenv("DASH_AUTH_PASS", "dash_pass")
EXEMPT_PATHS = {"/health", "/webhook"}
EXEMPT_PREFIXES = ("/webhook/",)


@server.middleware("http")
async def basic_auth_middleware(request: Request, call_next):
    path = request.url.path
    if path in EXEMPT_PATHS or path.startswith(EXEMPT_PREFIXES):
        return await call_next(request)

    if not AUTH_USER or not AUTH_PASS:
        return PlainTextResponse("Auth not configured", status_code=503)

    auth_header = request.headers.get("Authorization", "")
    scheme, _, token = auth_header.partition(" ")
    if scheme.lower() == "basic" and token:
        try:
            decoded = base64.b64decode(token, validate=True).decode("utf-8")
            user, sep, password = decoded.partition(":")
        except (ValueError, UnicodeDecodeError):
            user, sep, password = "", "", ""

        user_ok = secrets.compare_digest(user.encode("utf-8"), AUTH_USER.encode("utf-8"))
        pass_ok = secrets.compare_digest(password.encode("utf-8"), AUTH_PASS.encode("utf-8"))
        if sep and user_ok and pass_ok:
            return await call_next(request)

    return PlainTextResponse("Unauthorized", status_code=401, headers={"WWW-Authenticate": 'Basic realm="crypto"'})


@server.get("/health")
def health():
    return {"status": "ok"}


# ----- 5. Mount assets & Dash -----
server.mount("/crypto_assets", StaticFiles(directory="crypto_assets"), name="crypto_assets")
server.mount("/", WSGIMiddleware(app.server))


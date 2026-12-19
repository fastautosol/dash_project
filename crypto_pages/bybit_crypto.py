# 2026.12.19 — Bybit Crypto Screener Page
import dash
from fastapi import APIRouter
from pydantic import BaseModel

from crypto_assets.bybit_alert import (
    evaluate_sha_breakout_alerts,
    get_recent_alert_symbols,
    get_recent_alerts,
)
from crypto_assets.exchange_data import BYBIT_DATA, MAX_SPREAD_BPS
from crypto_assets.exchange_trading import BYBIT_TRADING
from crypto_assets.screener_template import ScreenerConfig, build_screener_page

router = APIRouter()


class BybitAlertEvalRequest(BaseModel):
    symbols: list[str] | None = None


@router.post("/api/bybit/alerts/evaluate")
def trigger_bybit_alert_evaluation(req: BybitAlertEvalRequest | None = None):
    return evaluate_sha_breakout_alerts(symbols=req.symbols if req else None)


def _make_position_filter():
    crypto_syms = set(BYBIT_DATA.fetch_symbols_by_asset_type("crypto") or ())
    return lambda p: bool(crypto_syms) and p.get("symbol") in crypto_syms


CONFIG = ScreenerConfig(
    prefix="by-cr",
    path="/",
    page_name="Bybit Crypto",
    order=0,
    page_title="Bybit Crypto Screener",
    section_title="Crypto Trading Info & Position Management",
    asset_label="Crypto",
    exchange_name="Bybit",
    data=BYBIT_DATA,
    trading=BYBIT_TRADING,
    positions_subtitle="Live Bybit V5 Linear",
    closed_subtitle="Bybit V5 Closed PnL (last 7d)",
    empty_grid_msg="Waiting for Bybit crypto market data (bronze.bybit_candles is empty)...",
    max_spread_bps=MAX_SPREAD_BPS,
    chart_refresh_ms=15_000,
    default_indicators=["ema50", "sma50"],
    default_qty="1",
    default_sl=3.0,
    default_tp=5.0,
    sl_min=-15.0,
    sl_max=5.0,
    tp_min=1.0,
    tp_max=25.0,
    fetch_grid_df=lambda: BYBIT_DATA.fetch_screener_df(),
    make_position_filter=_make_position_filter,
    get_recent_alerts=get_recent_alerts,
    get_recent_alert_symbols=get_recent_alert_symbols,
)

dash.register_page(__name__, path="/", name="Bybit Crypto", order=0, assets_folder="crypto_assets")
layout = build_screener_page(CONFIG)

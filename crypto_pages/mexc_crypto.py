# 2026.12.19 — MEXC Crypto Screener Page
import dash
from fastapi import APIRouter
from pydantic import BaseModel

from crypto_assets.exchange_data import MAX_SPREAD_BPS, MEXC_DATA
from crypto_assets.exchange_trading import MEXC_TRADING
from crypto_assets.mexc_alert import (
    evaluate_sha_breakout_alerts,
    get_recent_alert_symbols,
    get_recent_alerts,
)
from crypto_assets.screener_template import ScreenerConfig, build_screener_page

router = APIRouter()


class AlertEvalRequest(BaseModel):
    symbols: list[str] | None = None


@router.post("/api/alerts/evaluate")
def trigger_alert_evaluation(req: AlertEvalRequest | None = None):
    return evaluate_sha_breakout_alerts(symbols=req.symbols if req else None)


def _make_position_filter():
    tradfi_syms = set(MEXC_DATA.fetch_symbols_by_asset_type("tradfi") or ())
    return lambda p: (
        p.get("symbol") not in tradfi_syms
        and not p.get("symbol", "").split("/", 1)[0].upper().endswith("STOCK")
    )


CONFIG = ScreenerConfig(
    prefix="mx-cr",
    page_name="Mexc Crypto",
    order=2,
    page_title="MEXC Crypto Screener",
    section_title="MEXC Trading Info & Position Management",
    asset_label="Crypto",
    exchange_name="MEXC",
    data=MEXC_DATA,
    trading=MEXC_TRADING,
    positions_subtitle="Live MEXC USDT-M Swap",
    closed_subtitle="MEXC Closed PnL",
    empty_grid_msg="No instruments match the current market filters.",
    max_spread_bps=MAX_SPREAD_BPS,
    chart_refresh_ms=15_000,
    default_indicators=["ema50"],
    leverage_values=(10, 20, 25, 50, 75, 100),
    default_qty="1",
    default_sl=3.0,
    default_tp=5.0,
    sl_min=-10.0,
    sl_max=5.0,
    tp_min=1.0,
    tp_max=15.0,
    fetch_grid_df=lambda: MEXC_DATA.fetch_screener_df(),
    make_position_filter=_make_position_filter,
    get_recent_alerts=get_recent_alerts,
    get_recent_alert_symbols=get_recent_alert_symbols,
)

dash.register_page(__name__, name="Mexc Crypto", order=2, assets_folder="crypto_assets")
layout = build_screener_page(CONFIG)

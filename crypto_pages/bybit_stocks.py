# 2026.12.19 — Bybit xStocks (TradFi) Screener Page
import polars as pl
import dash

try:
    #from crypto_assets.bybit_func import (CANDLE_MINUTES, calc_active_tpsl_pct, calc_pos_margin, fetch_candles, fetch_screener_df, fetch_symbols_by_asset_type, fmt_price, fmt_spread, fmt_usdt, fmt_vol, is_valid_num)
    #from crypto_assets.bybit_trading import (send_market_order, close_linear_position, get_trading_state, get_closed_positions, update_linear_tpsl)
    from crypto_assets.exchange_data import BYBIT_DATA
    from crypto_assets.exchange_trading import BYBIT_TRADING
    from crypto_assets.screener_template import ExchangeAdapter, ScreenerConfig, build_screener_page
except ImportError:
    #from bybit_func import (CANDLE_MINUTES, calc_active_tpsl_pct, calc_pos_margin, fetch_candles, fetch_screener_df, fetch_symbols_by_asset_type, fmt_price, fmt_spread, fmt_usdt, fmt_vol, is_valid_num)
    #from bybit_trading import (send_market_order, close_linear_position, get_trading_state, get_closed_positions, update_linear_tpsl)
    from crypto_assets.exchange_data import BYBIT_DATA
    from crypto_assets.exchange_trading import BYBIT_TRADING
    from screener_template import ExchangeAdapter, ScreenerConfig, build_screener_page

MIN_STOCK_LEVERAGE = 20
MAX_STOCKS = 35

IMPORTANT_STOCK_BASES = {
    "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "META", "GOOGL",
    "COIN", "MSTR", "PLTR", "AMD", "NFLX", "HOOD", "CRCL",
    "AVGO", "ORCL", "INTC", "CRM", "UBER", "SHOP", "PYPL",
    "ABNB", "BA", "DIS", "JPM", "LLY", "WMT", "COST",
}

def _is_important_stock(symbol: str) -> bool:
    base = symbol.split("/", 1)[0].upper()
    candidates = {base}
    if len(base) > 3 and base.endswith("X"):
        candidates.add(base[:-1])
    return bool(candidates & IMPORTANT_STOCK_BASES)

def _get_filtered_stocks_df() -> pl.DataFrame:
    df = fetch_screener_df(asset_type="tradfi", max_spread_bps=None)
    if df.height == 0:
        return df
    df = df.filter(pl.col("max_leverage").fill_null(0) >= MIN_STOCK_LEVERAGE)
    if df.height == 0:
        return df
    important_df = df.filter(pl.col("symbol").map_elements(_is_important_stock, return_dtype=pl.Boolean))
    if important_df.height > 0:
        df = important_df
    return df.sort("turnover24h", descending=True, nulls_last=True).head(MAX_STOCKS)

def _make_position_filter():
    tradfi_syms = set(fetch_symbols_by_asset_type("tradfi") or ())
    return lambda p: bool(tradfi_syms) and p.get("symbol") in tradfi_syms

CONFIG = ScreenerConfig(
    prefix="by-st",
    path="/xstocks",
    page_name="Bybit xStocks",
    order=1,
    page_title="Bybit xStocks Screener",
    section_title="xStocks Trading Info & Position Management",
    asset_label="xStocks",
    badge_label="xStocks (>=20x)",
    exchange_name="Bybit",
    data=BYBIT_DATA,
    trading=BYBIT_TRADING,
    positions_subtitle="Live Bybit V5 Linear",
    closed_subtitle="Bybit V5 Closed PnL (last 7d)",
    empty_grid_msg="Waiting for Bybit xStocks (>=20x) market data (bronze.bybit_candles has no tradfi rows)...",
    chart_refresh_ms=30_000,
    default_indicators=["ema50", "vwap"],
    default_qty="0.1",
    default_sl=2.5,
    default_tp=3.0,
    sl_min=-15.0,
    sl_max=7.0,
    tp_min=1.0,
    tp_max=15.0,
    fetch_grid_df=_get_filtered_stocks_df,
    make_position_filter=_make_position_filter,
    adapter=ExchangeAdapter(
        candle_minutes=CANDLE_MINUTES,
        calc_active_tpsl_pct=calc_active_tpsl_pct,
        calc_pos_margin=calc_pos_margin,
        fetch_candles=fetch_candles,
        fetch_screener_df=fetch_screener_df,
        fmt_price=fmt_price,
        fmt_spread=fmt_spread,
        fmt_usdt=fmt_usdt,
        fmt_vol=fmt_vol,
        is_valid_num=is_valid_num,
        send_market_order=send_market_order,
        close_linear_position=close_linear_position,
        get_trading_state=get_trading_state,
        update_linear_tpsl=update_linear_tpsl,
        get_closed_positions=get_closed_positions,
    ),
)

dash.register_page(__name__, path="/xstocks", name="Bybit xStocks", order=1, assets_folder="crypto_assets")
layout = build_screener_page(CONFIG)

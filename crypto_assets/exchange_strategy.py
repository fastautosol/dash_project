# 2026.12.27 — Sablonosított stratégia-réteg: FilterConfig, RuleSet, közös kiértékelő és registry (alap: exchange_data.py)
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Callable

import polars as pl

from crypto_assets.exchange_data import (
    BB_LEN,
    BB_STD,
    DC_LEN,
    EMA_LEN,
    SHA_ATR_LEN,
    SHA_ATR_MULT,
    SHA_LEN,
    SHA_MIN_BUFFER_PCT,
    add_atr,
    add_bar_metrics,
    add_bollinger,
    add_donchian,
    add_ema,
    add_smoothed_ha,
    fmt_opt,
    fmt_pct_ratio,
    no_recent_expr,
    opt_float,
)

DEFAULT_ACTIVE_STRATEGIES: tuple[str, ...] = ("sha50_band_flip",)
DEFAULT_COOLDOWN_SEC = 1800
DEFAULT_OPPOSITE_COOLDOWN_SEC = 900


# --- Szűrő és stratégia szerződés ---
@dataclass(frozen=True)
class FilterConfig:
    min_turnover_24h: float | None = 1_500_000.0
    max_spread_bps: float | None = 10.0
    max_stale_minutes: int | None = 15

    min_vol_ratio_1h: float | None = None
    min_vol_ratio_4h: float | None = None
    min_body_atr: float | None = None
    min_body_ratio: float | None = None
    min_clv: float | None = None
    require_ema50: bool = False
    clean_lookback: int = 0


@dataclass(frozen=True)
class RuleSet:
    long_cond: pl.Expr
    short_cond: pl.Expr
    long_trigger: pl.Expr
    short_trigger: pl.Expr
    lookback_long: pl.Expr | None = None
    lookback_short: pl.Expr | None = None


PrepareFn = Callable[[pl.DataFrame, dict[str, Any]], pl.DataFrame]
RulesFn = Callable[[dict[str, Any]], RuleSet]
MetaFn = Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]]
MinIndBarsFn = Callable[[dict[str, Any]], int]
MetaFmtFn = Callable[[float, dict[str, Any], Callable[[float | None], str]], str]


@dataclass(frozen=True)
class StrategySpec:
    id: str
    label: str
    params: dict[str, Any]
    filters: FilterConfig
    prepare: PrepareFn
    rules: RulesFn
    meta: MetaFn
    min_ind_bars: MinIndBarsFn
    format_extra: MetaFmtFn | None = None
    cooldown_sec: int = DEFAULT_COOLDOWN_SEC
    opposite_cooldown_sec: int = DEFAULT_OPPOSITE_COOLDOWN_SEC
    require_candle_dir: bool = True

    def min_bars(self, candle_minutes: int) -> int:
        atr_len = int(self.params.get("atr_len", SHA_ATR_LEN))
        vol_win_4h = max(1, 240 // candle_minutes)
        return max(int(self.min_ind_bars(self.params)), atr_len, vol_win_4h + 2)


_BASE_FILTER = FilterConfig()
_IMPULSE_FILTER = replace(
    _BASE_FILTER,
    min_vol_ratio_1h=1.8,
    min_vol_ratio_4h=1.5,
    min_body_atr=0.60,
    min_body_ratio=0.50,
    min_clv=0.65,
    require_ema50=True,
    clean_lookback=4,
)


def _spec(
    strategy_id: str,
    label: str,
    *,
    params: dict[str, Any],
    prepare: PrepareFn,
    rules: RulesFn,
    meta: MetaFn,
    format_extra: MetaFmtFn,
    min_ind_bars: MinIndBarsFn,
    base_filter: FilterConfig = _BASE_FILTER,
    cooldown_sec: int = DEFAULT_COOLDOWN_SEC,
    opposite_cooldown_sec: int = DEFAULT_OPPOSITE_COOLDOWN_SEC,
    require_candle_dir: bool = True,
    **filter_overrides: Any,
) -> StrategySpec:
    return StrategySpec(
        id=strategy_id,
        label=label,
        params=params,
        filters=replace(base_filter, **filter_overrides) if filter_overrides else base_filter,
        prepare=prepare,
        rules=rules,
        meta=meta,
        min_ind_bars=min_ind_bars,
        format_extra=format_extra,
        cooldown_sec=cooldown_sec,
        opposite_cooldown_sec=opposite_cooldown_sec,
        require_candle_dir=require_candle_dir,
    )


def build_filter_expr(filters: FilterConfig, side: str) -> pl.Expr:
    cond = pl.lit(True)

    def _and(expr: pl.Expr) -> None:
        nonlocal cond
        cond = cond & expr.fill_null(False)

    if filters.min_turnover_24h is not None:
        _and(pl.col("turnover24h").is_finite() & (pl.col("turnover24h") >= float(filters.min_turnover_24h)))
    if filters.max_spread_bps is not None:
        _and(
            pl.col("spread_bps").is_finite()
            & (pl.col("spread_bps") >= 0.0)
            & (pl.col("spread_bps") <= float(filters.max_spread_bps))
        )
    if filters.min_vol_ratio_1h is not None:
        _and(pl.col("vol_ratio").is_finite() & (pl.col("vol_ratio") >= float(filters.min_vol_ratio_1h)))
    if filters.min_vol_ratio_4h is not None:
        _and(pl.col("vol_ratio_4h").is_finite() & (pl.col("vol_ratio_4h") >= float(filters.min_vol_ratio_4h)))
    if filters.min_body_atr is not None:
        _and(pl.col("body_atr").is_finite() & (pl.col("body_atr") >= float(filters.min_body_atr)))
    if filters.min_body_ratio is not None:
        _and(pl.col("body_ratio").is_finite() & (pl.col("body_ratio") >= float(filters.min_body_ratio)))
    if filters.min_clv is not None:
        clv_expr = pl.col("clv") if side == "LONG" else (1.0 - pl.col("clv"))
        _and(pl.col("clv").is_finite() & (clv_expr >= float(filters.min_clv)))
    if filters.require_ema50:
        ema_cmp = (pl.col("close") > pl.col("ema50")) if side == "LONG" else (pl.col("close") < pl.col("ema50"))
        _and(pl.col("ema50").is_finite() & ema_cmp)

    return cond


def _collect_signals(
    sig_df: pl.DataFrame,
    spec: StrategySpec,
    meta_fn: Callable[[dict[str, Any]], dict[str, Any]],
) -> list[dict[str, Any]]:
    if sig_df.height == 0:
        return []

    return [
        {
            "strategy_id": spec.id,
            "side": r["side"],
            "bar_time": int(r["time"]),
            "close": float(r["close"]),
            "trigger_level": float(r["trigger_level"]),
            "vol_ratio": opt_float(r.get("vol_ratio")),
            "vol_ratio_4h": opt_float(r.get("vol_ratio_4h")),
            "body_atr": opt_float(r.get("body_atr")),
            "body_ratio": opt_float(r.get("body_ratio")),
            "clv": opt_float(r.get("clv")),
            "spread_bps": opt_float(r.get("spread_bps")),
            "turnover24h": opt_float(r.get("turnover24h")),
            "meta": meta_fn(r),
        }
        for r in sig_df.to_dicts()
    ]


# --- Közös kiértékelő sablon ---
def evaluate_rule_strategy(
    df: pl.DataFrame,
    spec: StrategySpec,
    candle_minutes: int,
    last_only: bool = True,
) -> list[dict[str, Any]]:
    atr_len = int(spec.params.get("atr_len", SHA_ATR_LEN))
    lookback = max(0, int(spec.filters.clean_lookback))

    base = add_atr(df, length=atr_len, out_col="atr")
    if spec.filters.require_ema50 or "ema_len" in spec.params:
        base = add_ema(base, length=int(spec.params.get("ema_len", EMA_LEN)), out_col="ema50")
    base = add_bar_metrics(base, candle_minutes=candle_minutes, atr_col="atr", atr_len=atr_len)

    long_dir = (pl.col("close") > pl.col("open")) if spec.require_candle_dir else pl.lit(True)
    short_dir = (pl.col("close") < pl.col("open")) if spec.require_candle_dir else pl.lit(True)
    long_flt = build_filter_expr(spec.filters, "LONG")
    short_flt = build_filter_expr(spec.filters, "SHORT")

    # Éles módban átugorja a stratégia indikátorszámítását, ha az utolsó sor már a szűrőkön elbukik
    if last_only:
        pre_ok = base.tail(1).filter((long_flt & long_dir) | (short_flt & short_dir))
        if pre_ok.height == 0:
            return []

    calc = spec.prepare(base, spec.params)
    rules = spec.rules(spec.params)
    lb_long = rules.lookback_long if rules.lookback_long is not None else rules.long_cond
    lb_short = rules.lookback_short if rules.lookback_short is not None else rules.short_cond

    long_cond = (rules.long_cond & long_dir & no_recent_expr(lb_long, lookback) & long_flt).fill_null(False)
    short_cond = (rules.short_cond & short_dir & no_recent_expr(lb_short, lookback) & short_flt).fill_null(False)

    annotated = calc.with_columns(
        pl.when(long_cond)
        .then(pl.lit("LONG"))
        .when(short_cond)
        .then(pl.lit("SHORT"))
        .otherwise(None)
        .alias("side")
    ).with_columns(
        pl.when(pl.col("side") == "LONG")
        .then(rules.long_trigger)
        .otherwise(rules.short_trigger)
        .alias("trigger_level")
    )

    target = annotated.tail(1) if last_only else annotated
    sig_df = target.filter(pl.col("side").is_not_null())
    return _collect_signals(
        sig_df,
        spec,
        lambda r: {
            "atr_len": atr_len,
            "atr": opt_float(r.get("atr")),
            **spec.meta(r, spec.params),
        },
    )


# --- Stratégia-definíciók ---
def _prepare_sha50(df: pl.DataFrame, p: dict[str, Any]) -> pl.DataFrame:
    return add_smoothed_ha(
        df,
        length=int(p.get("sha_len", SHA_LEN)),
        atr_len=int(p.get("atr_len", SHA_ATR_LEN)),
        atr_mult=float(p.get("atr_mult", SHA_ATR_MULT)),
        min_buffer_pct=float(p.get("min_buffer_pct", SHA_MIN_BUFFER_PCT)),
    )


def _rules_sha50(_p: dict[str, Any]) -> RuleSet:
    bull_now = pl.col("sha_band_bull").is_finite()
    bear_now = pl.col("sha_band_bear").is_finite()
    bands_ok = (
        pl.col("sha_high").is_finite()
        & pl.col("sha_low").is_finite()
        & pl.col("sha_buffer").is_finite()
    )
    return RuleSet(
        long_cond=pl.col("sha_band_bear").shift(1).is_finite() & bull_now & bands_ok,
        short_cond=pl.col("sha_band_bull").shift(1).is_finite() & bear_now & bands_ok,
        long_trigger=pl.col("sha_high"),
        short_trigger=pl.col("sha_low"),
        lookback_long=bull_now,
        lookback_short=bear_now,
    )


def _meta_sha50(r: dict[str, Any], p: dict[str, Any]) -> dict[str, Any]:
    return {
        "sha_len": int(p.get("sha_len", SHA_LEN)),
        "buffer": opt_float(r.get("sha_buffer")),
    }


def _format_sha50_extra(trigger_level: float, meta: dict[str, Any], price_fmt: Callable[[float | None], str]) -> str:
    return f"SHA{meta.get('sha_len', SHA_LEN)}: {price_fmt(trigger_level)} | Buf: {price_fmt(meta.get('buffer'))}"


def _prepare_donchian(df: pl.DataFrame, p: dict[str, Any]) -> pl.DataFrame:
    return add_donchian(df, length=int(p.get("dc_len", DC_LEN)), shift_bars=1, prefix="dc_brk")


def _rules_donchian(_p: dict[str, Any]) -> RuleSet:
    above = pl.col("close") > pl.col("dc_brk_upper")
    below = pl.col("close") < pl.col("dc_brk_lower")
    prev_upper = pl.col("dc_brk_upper").shift(1)
    prev_lower = pl.col("dc_brk_lower").shift(1)
    prev_close = pl.col("close").shift(1)
    return RuleSet(
        long_cond=pl.col("dc_brk_upper").is_finite() & prev_upper.is_finite() & above & (prev_close <= prev_upper),
        short_cond=pl.col("dc_brk_lower").is_finite() & prev_lower.is_finite() & below & (prev_close >= prev_lower),
        long_trigger=pl.col("dc_brk_upper"),
        short_trigger=pl.col("dc_brk_lower"),
        lookback_long=above,
        lookback_short=below,
    )


def _meta_donchian(r: dict[str, Any], p: dict[str, Any]) -> dict[str, Any]:
    return {
        "dc_len": int(p.get("dc_len", DC_LEN)),
        "dc_upper": opt_float(r.get("dc_brk_upper")),
        "dc_lower": opt_float(r.get("dc_brk_lower")),
    }


def _format_donchian_extra(trigger_level: float, meta: dict[str, Any], price_fmt: Callable[[float | None], str]) -> str:
    return f"DC{meta.get('dc_len', DC_LEN)}: {price_fmt(trigger_level)}"


def _prepare_bb(df: pl.DataFrame, p: dict[str, Any]) -> pl.DataFrame:
    return add_bollinger(df, length=int(p.get("bb_len", BB_LEN)), std_mult=float(p.get("bb_std", BB_STD)))


def _rules_bb(p: dict[str, Any]) -> RuleSet:
    min_bb_width = float(p.get("min_bb_width", 0.01))
    prev_close = pl.col("close").shift(1)
    prev_lower = pl.col("bb_lower").shift(1)
    prev_upper = pl.col("bb_upper").shift(1)
    width_ok = pl.col("bb_width").is_finite() & (pl.col("bb_width") >= min_bb_width)

    reclaim_long = prev_lower.is_finite() & (prev_close < prev_lower) & (pl.col("close") >= pl.col("bb_lower"))
    reclaim_short = prev_upper.is_finite() & (prev_close > prev_upper) & (pl.col("close") <= pl.col("bb_upper"))
    return RuleSet(
        long_cond=pl.col("bb_lower").is_finite() & width_ok & reclaim_long,
        short_cond=pl.col("bb_upper").is_finite() & width_ok & reclaim_short,
        long_trigger=pl.col("bb_lower"),
        short_trigger=pl.col("bb_upper"),
        lookback_long=reclaim_long,
        lookback_short=reclaim_short,
    )


def _meta_bb(r: dict[str, Any], p: dict[str, Any]) -> dict[str, Any]:
    return {
        "bb_len": int(p.get("bb_len", BB_LEN)),
        "bb_std": float(p.get("bb_std", BB_STD)),
        "bb_middle": opt_float(r.get("bb_middle")),
        "bb_width": opt_float(r.get("bb_width")),
        "bb_pct_b": opt_float(r.get("bb_pct_b")),
    }


def _format_bb_extra(trigger_level: float, meta: dict[str, Any], price_fmt: Callable[[float | None], str]) -> str:
    width_pct = meta.get("bb_width")
    w_str = f"{width_pct * 100:.2f}%" if width_pct is not None else "—"
    return f"BB{meta.get('bb_len', BB_LEN)}: {price_fmt(trigger_level)} | W: {w_str}"


# --- Registry, kiértékelő és üzenetformázó ---
STRATEGIES: dict[str, StrategySpec] = {
    s.id: s
    for s in (
        _spec(
            "sha50_band_flip",
            "IMPULSE",
            params={
                "sha_len": SHA_LEN,
                "atr_len": SHA_ATR_LEN,
                "atr_mult": SHA_ATR_MULT,
                "min_buffer_pct": SHA_MIN_BUFFER_PCT,
                "ema_len": EMA_LEN,
            },
            prepare=_prepare_sha50,
            rules=_rules_sha50,
            meta=_meta_sha50,
            format_extra=_format_sha50_extra,
            min_ind_bars=lambda p: int(p.get("atr_len", SHA_ATR_LEN)) * 2,
            base_filter=_IMPULSE_FILTER,
            min_vol_ratio_1h=2.5,
            min_vol_ratio_4h=2.0,
            min_body_atr=0.85,
            min_body_ratio=0.55,
            min_clv=0.70,
        ),
        _spec(
            "donchian_breakout",
            "DONCHIAN",
            params={"dc_len": DC_LEN, "atr_len": SHA_ATR_LEN, "ema_len": EMA_LEN},
            prepare=_prepare_donchian,
            rules=_rules_donchian,
            meta=_meta_donchian,
            format_extra=_format_donchian_extra,
            min_ind_bars=lambda p: max(int(p.get("dc_len", DC_LEN)) + 2, int(p.get("atr_len", SHA_ATR_LEN)) * 2),
            base_filter=_IMPULSE_FILTER,
        ),
        _spec(
            "bb_reversion",
            "BB REV",
            params={"bb_len": BB_LEN, "bb_std": BB_STD, "atr_len": SHA_ATR_LEN, "min_bb_width": 0.01},
            prepare=_prepare_bb,
            rules=_rules_bb,
            meta=_meta_bb,
            format_extra=_format_bb_extra,
            min_ind_bars=lambda p: int(p.get("bb_len", BB_LEN)) + 2,
            min_body_ratio=0.40,
        ),
    )
}


def resolve_strategies(strategy_ids: tuple[str, ...] | list[str]) -> list[StrategySpec]:
    resolved: list[StrategySpec] = []
    for sid in dict.fromkeys(strategy_ids):
        if sid not in STRATEGIES:
            raise ValueError(f"Unknown strategy id: {sid!r}. Available: {sorted(STRATEGIES)}")
        resolved.append(STRATEGIES[sid])
    return resolved


def evaluate_strategies(
    df_norm: pl.DataFrame,
    specs: list[StrategySpec],
    candle_minutes: int,
    last_only: bool = True,
) -> list[dict[str, Any]]:
    """Normalizált OHLCV DataFrame-en lefuttatja a megadott stratégiákat (live + offline paritás)."""
    signals: list[dict[str, Any]] = []
    for spec in specs:
        if df_norm.height < spec.min_bars(candle_minutes):
            continue
        signals.extend(evaluate_rule_strategy(df_norm, spec, candle_minutes, last_only))
    return signals


def format_signal_message(
    sig: dict[str, Any],
    spec: StrategySpec,
    exchange_label: str,
    symbol: str,
    timeframe: str,
    time_cet: str,
    price_fmt: Callable[[float | None], str] = lambda v: fmt_opt(v, ".4f"),
    vol_fmt: Callable[[float | None], str] = lambda v: fmt_opt(v, ".0f"),
) -> str:
    side = sig["side"]
    icon = "🟢" if side == "LONG" else "🔴"
    meta = sig.get("meta") or {}
    atr_len = meta.get("atr_len", SHA_ATR_LEN)

    extra = (
        spec.format_extra(sig["trigger_level"], meta, price_fmt)
        if spec.format_extra
        else f"Ref: {price_fmt(sig['trigger_level'])}"
    )

    return (
        f"{icon} {exchange_label} {timeframe} {side} {spec.label} | {symbol}\n"
        f"Price: {price_fmt(sig['close'])} ({extra})\n"
        f"Body: {fmt_opt(sig.get('body_atr'), '.2f', 'x')} ATR{atr_len} "
        f"({fmt_pct_ratio(sig.get('body_ratio'))} | CLV {fmt_pct_ratio(sig.get('clv'))})\n"
        f"Vol: {fmt_opt(sig.get('vol_ratio'), '.2f', 'x')} (1h) / {fmt_opt(sig.get('vol_ratio_4h'), '.2f', 'x')} (4h) "
        f"| Spread: {fmt_opt(sig.get('spread_bps'), '.1f', ' bps')} | 24h: {vol_fmt(sig.get('turnover24h'))}\n"
        f"Time (CET): {time_cet}"
    )

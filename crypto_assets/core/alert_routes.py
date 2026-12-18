# 2026.12.18 — Shared FastAPI Alert Evaluation & Recent Alerts Router
from __future__ import annotations

import hmac
import os

from fastapi import APIRouter, Header, HTTPException, Query
from pydantic import BaseModel, Field

from ..exchanges.bybit import bybit_alert_engine
from ..exchanges.mexc import mexc_alert_engine
from .alert_engine import AlertEngine

ALERT_ENGINES: dict[str, AlertEngine] = {
    "bybit": bybit_alert_engine,
    "mexc": mexc_alert_engine,
}

_ALERT_API_TOKEN = os.getenv("ALERTS_API_TOKEN", "").strip()

router = APIRouter(prefix="/api/alerts", tags=["alerts"])


class AlertEvaluateRequest(BaseModel):
    symbols: list[str] | None = None
    asset_type: str | None = "crypto"
    use_closed_bar: bool = True
    send_webhook: bool = True


def _get_engine(exchange: str) -> AlertEngine:
    engine = ALERT_ENGINES.get(exchange.strip().lower())
    if engine is None:
        raise HTTPException(
            status_code=404,
            detail=f"Ismeretlen exchange: {exchange!r}. Elérhető: {', '.join(sorted(ALERT_ENGINES))}",
        )
    return engine


def _verify_token(x_alert_token: str | None) -> None:
    if not _ALERT_API_TOKEN:
        return
    if not x_alert_token or not hmac.compare_digest(x_alert_token, _ALERT_API_TOKEN):
        raise HTTPException(status_code=401, detail="Érvénytelen vagy hiányzó X-Alert-Token.")


@router.post("/{exchange}/evaluate")
def evaluate_alerts(
    exchange: str,
    body: AlertEvaluateRequest = AlertEvaluateRequest(),
    x_alert_token: str | None = Header(default=None),
) -> dict:
    _verify_token(x_alert_token)
    engine = _get_engine(exchange)
    return engine.evaluate(
        symbols=body.symbols,
        asset_type=body.asset_type,
        use_closed_bar=body.use_closed_bar,
        send_webhook=body.send_webhook,
    )


@router.get("/{exchange}/recent")
def recent_alerts(
    exchange: str,
    hours: int | None = Query(default=None, ge=1, le=168),
    limit: int = Query(default=50, ge=1, le=200),
    x_alert_token: str | None = Header(default=None),
) -> dict:
    _verify_token(x_alert_token)
    engine = _get_engine(exchange)
    rows = engine.get_recent_alerts(hours=hours, limit=limit)
    return {"ok": True, "exchange": engine.cfg.exchange_id, "count": len(rows), "alerts": rows}

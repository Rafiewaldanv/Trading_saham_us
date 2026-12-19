from __future__ import annotations

import asyncio
import json
from typing import Any, Dict, Optional

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from rt_bridge.bridge import (
    CustomAdvisorFn,
    CustomTelegramFn,
    process_signal_background,
)
from rt_bridge.journal import SignalJournal
from rt_bridge.security import (
    HEADER_SIGNATURE,
    HEADER_TIMESTAMP,
    get_webhook_secret,
    verify_webhook_request,
)


def create_rt_router(
    journal: Optional[SignalJournal] = None,
    advisor_fn: Optional[CustomAdvisorFn] = None,
    telegram_fn: Optional[CustomTelegramFn] = None,
) -> APIRouter:
    """Membuat APIRouter FastAPI dengan endpoint POST /api/rt-signal (< 50ms 202 Accepted)."""
    router = APIRouter()
    active_journal = journal or SignalJournal("data/signal_journal.json")

    @router.get("/health")
    async def health_check() -> Dict[str, str]:
        return {"status": "ok", "service": "idx-pulse-rt-bridge"}

    @router.post("/api/rt-signal", status_code=202)
    async def receive_rt_signal(request: Request) -> JSONResponse:
        raw_body = await request.body()
        ts_header = request.headers.get(HEADER_TIMESTAMP)
        sig_header = request.headers.get(HEADER_SIGNATURE)

        is_valid, reason = verify_webhook_request(
            secret=get_webhook_secret(),
            timestamp_header=ts_header,
            signature_header=sig_header,
            raw_body=raw_body,
        )
        if not is_valid:
            return JSONResponse(
                status_code=401,
                content={"status": "unauthorized", "detail": reason},
            )

        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return JSONResponse(
                status_code=400,
                content={"status": "bad_request", "detail": "Invalid JSON payload"},
            )

        if not isinstance(payload, dict) or not payload.get("event_id"):
            return JSONResponse(
                status_code=400,
                content={"status": "bad_request", "detail": "Missing event_id"},
            )

        event_id = str(payload["event_id"])
        if active_journal.is_duplicate_or_mark(event_id):
            return JSONResponse(
                status_code=202,
                content={"status": "duplicate_ignored", "event_id": event_id},
            )

        # Jalankan AI Advisor + Telegram + Journal di background agar respons < 50ms
        asyncio.create_task(
            process_signal_background(
                payload=payload,
                journal=active_journal,
                advisor_fn=advisor_fn,
                telegram_fn=telegram_fn,
            )
        )

        return JSONResponse(
            status_code=202,
            content={"status": "accepted", "event_id": event_id},
        )

    return router

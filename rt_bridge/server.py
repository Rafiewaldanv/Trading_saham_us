from __future__ import annotations

import os
import sys
from pathlib import Path

# Pastikan root proyek (app-trading-US) masuk sys.path agar ai_advisor & telegram_bot terimpor
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import uvicorn
from fastapi import FastAPI

from rt_bridge.router import create_rt_router


def create_app() -> FastAPI:
    app = FastAPI(
        title="IDX Pulse AI - Real-Time Signal Bridge",
        version="0.3.0",
    )
    app.include_router(create_rt_router())
    return app


app = create_app()

if __name__ == "__main__":
    host = os.getenv("RT_BRIDGE_HOST", "127.0.0.1")
    port = int(os.getenv("RT_BRIDGE_PORT", "8000"))
    uvicorn.run("rt_bridge.server:app", host=host, port=port, reload=False)

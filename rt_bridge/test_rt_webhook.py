from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Dict, List

from fastapi import FastAPI
from fastapi.testclient import TestClient

from rt_bridge.journal import SignalJournal
from rt_bridge.router import create_rt_router
from rt_bridge.security import sign_webhook_request


def sample_signal_payload(
    event_id: str = "11111111-2222-3333-4444-555555555555",
    event_type: str = "fibo_bounce_golden_pocket",
    is_weekend: bool = False,
) -> Dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "symbol": "BTCUSDT",
        "exchange": "binance",
        "tf": "15m",
        "ts": 1702500000000,
        "price": 78.0,
        "context": {
            "fibo_range": 40.0,
            "fibo_source": "wick",
            "fibo_high": 100.0,
            "fibo_low": 60.0,
            "fibo_levels": {
                "high": 100.0,
                "low": 60.0,
                "lvl_382": 84.72,
                "lvl_500": 80.0,
                "lvl_618": 75.28,
                "ext_1272": 110.88,
                "ext_1618": 124.72,
            },
            "fibo_major_levels": None,
            "ma": {"ma10": 70.5, "ma20": 70.2, "ma50": 70.0},
            "rsi14": 52.4,
            "vol_ratio": 2.9,
            "structure": {"higher_low": True, "lower_low": False, "invalid_below": 60.0},
            "is_weekend_session": is_weekend,
        },
        "confluence_score": {
            "total": 6,
            "breakdown": [
                ["golden_pocket", 2],
                ["volume_spike", 2],
                ["above_ma50", 1],
                ["rsi_healthy", 1],
            ],
        },
        "candle": {
            "open_time": 1702500000000,
            "open": 71.0,
            "high": 78.5,
            "low": 71.0,
            "close": 78.0,
            "volume": 300.0,
        },
    }


class TestRtWebhookFase3(unittest.TestCase):
    def setUp(self) -> None:
        self.secret = "dev_secret_key_123"
        os.environ["RT_WEBHOOK_SECRET"] = self.secret
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.journal_path = Path(self.tmp_dir.name) / "signal_journal.json"
        self.journal = SignalJournal(self.journal_path)
        self.advisor_calls: List[str] = []
        self.telegram_calls: List[str] = []

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def _build_app(self, advisor_delay_sec: float = 0.0) -> FastAPI:
        def mock_advisor(payload: Dict[str, Any]) -> Dict[str, Any]:
            if advisor_delay_sec > 0:
                time.sleep(advisor_delay_sec)
            self.advisor_calls.append(payload["event_id"])
            return {
                "verdict": "STRONG BUY",
                "rr_ratio": "1:3.2",
                "tp1": 84.72,
                "tp2": 100.0,
                "tp3": 110.88,
                "cut_loss": 59.7,
            }

        def mock_telegram(msg: str, payload: Dict[str, Any]) -> None:
            self.telegram_calls.append(msg)

        app = FastAPI()
        app.include_router(
            create_rt_router(
                journal=self.journal,
                advisor_fn=mock_advisor,
                telegram_fn=mock_telegram,
            )
        )
        return app

    def _signed_headers(self, body: str, ts_ms: int) -> Dict[str, str]:
        sig = sign_webhook_request(self.secret, ts_ms, body)
        return {
            "Content-Type": "application/json",
            "X-Timestamp": str(ts_ms),
            "X-Signature-256": sig,
        }

    def test_1_valid_hmac_202_under_50ms_and_background_journal(self) -> None:
        # Simulasikan LLM ai_advisor lambat (350ms), HTTP wajib tetap balas < 50ms
        app = self._build_app(advisor_delay_sec=0.35)
        body = json.dumps(sample_signal_payload())
        ts_ms = int(time.time() * 1000)

        with TestClient(app) as client:
            client.get("/health")
            t_start = time.perf_counter()
            resp = client.post(
                "/api/rt-signal",
                content=body.encode("utf-8"),
                headers=self._signed_headers(body, ts_ms),
            )
            elapsed_ms = (time.perf_counter() - t_start) * 1000.0

            self.assertEqual(resp.status_code, 202)
            self.assertLess(elapsed_ms, 50.0, f"Handler terlalu lambat: {elapsed_ms:.2f}ms")

            # Tunggu background task selesai menulis ke signal_journal.json
            for _ in range(40):
                if self.journal_path.exists():
                    break
                time.sleep(0.05)

        self.assertTrue(self.journal_path.exists())
        records = json.loads(self.journal_path.read_text(encoding="utf-8"))
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["symbol"], "BTCUSDT")
        self.assertEqual(records[0]["ai_verdict"]["verdict"], "STRONG BUY")
        self.assertTrue(records[0]["telegram_sent"])
        self.assertEqual(len(self.telegram_calls), 1)

    def test_2_reject_invalid_signature(self) -> None:
        app = self._build_app()
        body = json.dumps(sample_signal_payload())
        ts_ms = int(time.time() * 1000)
        headers = self._signed_headers(body, ts_ms)
        headers["X-Signature-256"] = "sha256=0000deadbeef"

        with TestClient(app) as client:
            resp = client.post("/api/rt-signal", content=body.encode("utf-8"), headers=headers)
            self.assertEqual(resp.status_code, 401)

    def test_3_antireplay_window_5_minutes(self) -> None:
        app = self._build_app()
        body = json.dumps(sample_signal_payload())
        now_ms = int(time.time() * 1000)

        with TestClient(app) as client:
            # Expired (-301 detik) -> 401
            old_ts = now_ms - 301_000
            r_old = client.post(
                "/api/rt-signal",
                content=body.encode("utf-8"),
                headers=self._signed_headers(body, old_ts),
            )
            self.assertEqual(r_old.status_code, 401)

            # Masa depan (+301 detik) -> 401
            future_ts = now_ms + 301_000
            r_fut = client.post(
                "/api/rt-signal",
                content=body.encode("utf-8"),
                headers=self._signed_headers(body, future_ts),
            )
            self.assertEqual(r_fut.status_code, 401)

    def test_4_idempotency_duplicate_event_id(self) -> None:
        app = self._build_app()
        body = json.dumps(sample_signal_payload(event_id="dup-event-999"))
        ts_ms = int(time.time() * 1000)

        with TestClient(app) as client:
            r1 = client.post(
                "/api/rt-signal",
                content=body.encode("utf-8"),
                headers=self._signed_headers(body, ts_ms),
            )
            r2 = client.post(
                "/api/rt-signal",
                content=body.encode("utf-8"),
                headers=self._signed_headers(body, ts_ms),
            )
            self.assertEqual(r1.status_code, 202)
            self.assertEqual(r2.status_code, 202)
            self.assertEqual(r2.json()["status"], "duplicate_ignored")

            for _ in range(30):
                if len(self.advisor_calls) >= 1:
                    break
                time.sleep(0.05)

        self.assertEqual(len(self.advisor_calls), 1)
        self.assertEqual(len(self.telegram_calls), 1)

    def test_5_invalidation_event_and_weekend_flag(self) -> None:
        app = self._build_app()
        body = json.dumps(
            sample_signal_payload(
                event_id="inv-event-777",
                event_type="fibo_invalidate_lower_low",
                is_weekend=True,
            )
        )
        ts_ms = int(time.time() * 1000)

        with TestClient(app) as client:
            resp = client.post(
                "/api/rt-signal",
                content=body.encode("utf-8"),
                headers=self._signed_headers(body, ts_ms),
            )
            self.assertEqual(resp.status_code, 202)
            for _ in range(30):
                if self.journal_path.exists():
                    break
                time.sleep(0.05)

        self.assertEqual(len(self.telegram_calls), 1)
        self.assertIn("WEEKEND SESSION", self.telegram_calls[0])


if __name__ == "__main__":
    unittest.main()


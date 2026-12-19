from __future__ import annotations

import asyncio
import importlib
import inspect
import json
import os
import urllib.request
from typing import Any, Callable, Dict, Optional

from rt_bridge.journal import SignalJournal

# Hook opsional yang bisa di-override atau di-mock saat testing
CustomAdvisorFn = Callable[[Dict[str, Any]], Any]
CustomTelegramFn = Callable[[str, Dict[str, Any]], Any]


def _build_fallback_ai_verdict(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Menghasilkan struktur verdict, R:R, TP1-3, dan cut loss dari level Fibo Rust
    jika ai_advisor.py belum memiliki fungsi real-time atau API key LLM belum aktif."""
    price = float(payload.get("price", 0.0))
    event_type = str(payload.get("event_type", ""))
    ctx = payload.get("context") or {}
    fibo = ctx.get("fibo_levels") or {}
    fibo_high = fibo.get("high") or ctx.get("fibo_high") or price * 1.03
    fibo_low = fibo.get("low") or ctx.get("fibo_low") or price * 0.97
    ext_1272 = fibo.get("ext_1272") or price * 1.06
    ext_1618 = fibo.get("ext_1618") or price * 1.10

    if event_type in ("fibo_invalidate_lower_low", "ma_cross_death"):
        return {
            "source": "rt_fallback_rule",
            "verdict": "AVOID / CUT LOSS" if event_type == "fibo_invalidate_lower_low" else "BEARISH WARNING",
            "rr_ratio": "N/A (Defensive)",
            "tp1": None,
            "tp2": None,
            "tp3": None,
            "cut_loss": round(float(fibo_low), 4),
            "summary": f"Struktur patah di bawah {fibo_low}; prioritaskan proteksi modal.",
        }

    cut_loss = round(float(fibo_low) * 0.995, 4)
    risk = max(price - cut_loss, price * 0.005)
    tp1 = round(float(fibo_high), 4) if float(fibo_high) > price else round(price + 1.5 * risk, 4)
    tp2 = round(float(ext_1272), 4)
    tp3 = round(float(ext_1618), 4)
    rr = round((tp1 - price) / risk, 2) if risk > 0 else 0.0

    return {
        "source": "rt_fallback_rule",
        "verdict": "BUY ON CONFLUENCE",
        "rr_ratio": f"1:{rr}",
        "tp1": tp1,
        "tp2": tp2,
        "tp3": tp3,
        "cut_loss": cut_loss,
        "summary": f"Confluence Grade A ({payload.get('confluence_score', {}).get('total', 0)}/6) terkonfirmasi.",
    }


async def _invoke_callable(fn: Callable[..., Any], *args: Any) -> Any:
    if inspect.iscoroutinefunction(fn):
        return await fn(*args)
    res = await asyncio.to_thread(fn, *args)
    if inspect.isawaitable(res):
        return await res
    return res


async def run_ai_advisor_adapter(
    payload: Dict[str, Any], custom_fn: Optional[CustomAdvisorFn] = None
) -> Dict[str, Any]:
    """Memanggil ai_advisor.py milik aplikasi utama secara non-blocking."""
    if custom_fn is not None:
        result = await _invoke_callable(custom_fn, payload)
        return result if isinstance(result, dict) else {"raw_verdict": str(result)}

    try:
        mod = importlib.import_module("ai_advisor")
        for candidate_name in (
            "analyze_rt_signal",
            "analyze_realtime_signal",
            "analyze_signal",
            "get_ai_verdict",
            "evaluate_signal",
        ):
            fn = getattr(mod, candidate_name, None)
            if callable(fn):
                result = await _invoke_callable(fn, payload)
                if isinstance(result, dict):
                    return result
                return {"source": f"ai_advisor.{candidate_name}", "raw_verdict": str(result)}
    except Exception as exc:
        fallback = _build_fallback_ai_verdict(payload)
        fallback["advisor_note"] = f"Fallback aktif ({exc})"
        return fallback

    return _build_fallback_ai_verdict(payload)


def format_telegram_message(payload: Dict[str, Any], ai_result: Dict[str, Any]) -> str:
    """Menyusun pesan notifikasi Telegram yang ringkas dan siap eksekusi."""
    symbol = payload.get("symbol", "UNKNOWN")
    event_type = str(payload.get("event_type", "")).upper()
    tf = payload.get("tf", "15m")
    price = payload.get("price", 0.0)
    score = (payload.get("confluence_score") or {}).get("total", 0)
    ctx = payload.get("context") or {}
    ma = ctx.get("ma") or {}
    fibo = ctx.get("fibo_levels") or {}
    weekend_tag = "\n⚠️ *WEEKEND SESSION* (Likuiditas tipis, waspada wick)" if ctx.get("is_weekend_session") else ""

    lines = [
        f"🚨 *RT SIGNAL [{symbol} • {tf}]*",
        f"Event: `{event_type}` | Skor: *{score}/6*",
        f"Harga: `{price}`{weekend_tag}",
        "",
        "*Konteks Teknikal:*",
        f"• GP 25D: `{fibo.get('lvl_618')}` – `{fibo.get('lvl_382')}` | Inv: `{fibo.get('low')}`",
        f"• MA10/20/50: `{ma.get('ma10')}` / `{ma.get('ma20')}` / `{ma.get('ma50')}`",
        f"• RSI14: `{ctx.get('rsi14')}` | Vol Ratio: `{ctx.get('vol_ratio')}x`",
        "",
        "*AI Advisor:*",
        f"• Verdict: *{ai_result.get('verdict', ai_result.get('raw_verdict', '-'))}*",
        f"• R:R: `{ai_result.get('rr_ratio', '-')}` | CL: `{ai_result.get('cut_loss', '-')}`",
        f"• TP1/TP2/TP3: `{ai_result.get('tp1')}` / `{ai_result.get('tp2')}` / `{ai_result.get('tp3')}`",
    ]
    return "\n".join(lines)


async def run_telegram_adapter(
    message: str,
    payload: Dict[str, Any],
    custom_fn: Optional[CustomTelegramFn] = None,
) -> bool:
    """Mengirim alert via telegram_bot.py atau Bot API ENV fallback."""
    if custom_fn is not None:
        await _invoke_callable(custom_fn, message, payload)
        return True

    try:
        mod = importlib.import_module("telegram_bot")
        for candidate_name in (
            "send_rt_signal_alert",
            "send_signal_alert",
            "send_alert",
            "send_message",
            "notify",
        ):
            fn = getattr(mod, candidate_name, None)
            if callable(fn):
                sig = inspect.signature(fn)
                if len(sig.parameters) >= 2:
                    await _invoke_callable(fn, message, payload)
                else:
                    await _invoke_callable(fn, message)
                return True
    except Exception:
        pass

    # Fallback langsung ke Telegram Bot API jika ENV tersedia
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if token and chat_id:
        def _post_tg() -> None:
            url = f"https://api.telegram.org/bot{token}/sendMessage"
            data = json.dumps(
                {"chat_id": chat_id, "text": message, "parse_mode": "Markdown"}
            ).encode("utf-8")
            req = urllib.request.Request(
                url, data=data, headers={"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=8) as resp:
                resp.read()

        try:
            await asyncio.to_thread(_post_tg)
            return True
        except Exception as exc:
            print(f"[TELEGRAM] Gagal kirim via Bot API: {exc}")
            return False

    print(f"[TELEGRAM-DRYRUN]\n{message}\n")
    return False


async def process_signal_background(
    payload: Dict[str, Any],
    journal: SignalJournal,
    advisor_fn: Optional[CustomAdvisorFn] = None,
    telegram_fn: Optional[CustomTelegramFn] = None,
) -> None:
    """Pipeline background setelah HTTP 202 Accepted dikembalikan ke Rust."""
    event_id = str(payload.get("event_id", ""))
    try:
        ai_result = await run_ai_advisor_adapter(payload, custom_fn=advisor_fn)
        tg_message = format_telegram_message(payload, ai_result)
        tg_sent = await run_telegram_adapter(tg_message, payload, custom_fn=telegram_fn)

        await journal.append_entry(
            {
                "event_id": event_id,
                "symbol": payload.get("symbol"),
                "exchange": payload.get("exchange"),
                "tf": payload.get("tf"),
                "event_type": payload.get("event_type"),
                "ts": payload.get("ts"),
                "price": payload.get("price"),
                "confluence_score": payload.get("confluence_score"),
                "context": payload.get("context"),
                "ai_verdict": ai_result,
                "telegram_sent": tg_sent,
            }
        )
        print(
            f"[RT-BRIDGE] Processed {payload.get('symbol')} {payload.get('event_type')} "
            f"(event_id={event_id[:8]}..., tg_sent={tg_sent})"
        )
    except Exception as exc:
        journal.unmark(event_id)
        print(f"[RT-BRIDGE] Error background processing {event_id}: {exc}")

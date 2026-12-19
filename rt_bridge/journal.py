from __future__ import annotations

import asyncio
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


class SignalJournal:
    """Penyimpanan atomik ke data/signal_journal.json + cache deduplikasi event_id O(1)."""

    def __init__(self, journal_path: str | Path = "data/signal_journal.json") -> None:
        self.path = Path(journal_path)
        self._lock = asyncio.Lock()
        self._seen_ids: set[str] = set()
        self._bootstrap_seen_ids()

    def _bootstrap_seen_ids(self) -> None:
        if not self.path.exists():
            return
        try:
            raw = self.path.read_text(encoding="utf-8").strip()
            if not raw:
                return
            data = json.loads(raw)
            records = data if isinstance(data, list) else data.get("signals", [])
            if isinstance(records, list):
                for item in records:
                    if isinstance(item, dict) and item.get("event_id"):
                        self._seen_ids.add(str(item["event_id"]))
        except Exception:
            # Jika file lama rusak, tetap aman dan tidak memblokir startup
            pass

    def is_duplicate_or_mark(self, event_id: str) -> bool:
        """Cek cepat di RAM (< 0.01ms) agar handler HTTP bisa langsung membalas 202."""
        if event_id in self._seen_ids:
            return True
        self._seen_ids.add(event_id)
        return False

    def unmark(self, event_id: str) -> None:
        self._seen_ids.discard(event_id)

    async def append_entry(self, entry: Dict[str, Any]) -> None:
        """Menulis entri sinyal secara atomik agar signal_journal.json tidak korup."""
        async with self._lock:
            await asyncio.to_thread(self._write_atomic_sync, entry)

    def _write_atomic_sync(self, entry: Dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        existing_container: Any = []

        if self.path.exists():
            raw = self.path.read_text(encoding="utf-8").strip()
            if raw:
                try:
                    existing_container = json.loads(raw)
                except json.JSONDecodeError:
                    existing_container = []

        record = {
            "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
            **entry,
        }

        if isinstance(existing_container, list):
            existing_container.append(record)
            updated_data: Any = existing_container
        elif isinstance(existing_container, dict) and isinstance(
            existing_container.get("signals"), list
        ):
            existing_container["signals"].append(record)
            updated_data = existing_container
        else:
            updated_data = [record]

        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.path.parent), prefix=".journal_", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as tmp_file:
                json.dump(updated_data, tmp_file, ensure_ascii=False, indent=2)
            os.replace(tmp_name, self.path)
        finally:
            if os.path.exists(tmp_name):
                try:
                    os.remove(tmp_name)
                except OSError:
                    pass

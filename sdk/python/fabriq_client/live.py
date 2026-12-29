"""Deterministic LiveWindow delta reducer and SSE frame parser."""

from __future__ import annotations

import copy
import json
from dataclasses import dataclass
from typing import Any, Iterable, Iterator

from .models import LiveDelta


@dataclass
class _Entry:
    agg_id: str
    version: int
    row: dict[str, Any]
    cursor: dict[str, Any] | None = None


def _clamp(index: int, upper: int) -> int:
    if index < 0:
        return 0
    if index > upper:
        return upper
    return index


class LiveWindow:
    """Deterministic client-side reducer for Fabriq LiveQuery delta streams.

    Handles snapshot, enter, leave, move, update, and reset operations (plus
    match/unmatch aliases for streamed views), ignores stale or duplicate
    versions, and tracks ``last_event_id`` for SSE ``Last-Event-ID`` catch-up.
    """

    def __init__(self) -> None:
        self._entries: list[_Entry] = []
        self.last_event_id: str | None = None

    @property
    def rows(self) -> list[dict[str, Any]]:
        """Returns a deep-copied snapshot of the visible rows."""
        return [copy.deepcopy(entry.row) for entry in self._entries]

    def _index_of(self, agg_id: str, fallback: int = -1) -> int:
        if agg_id:
            for idx, entry in enumerate(self._entries):
                if entry.agg_id == agg_id:
                    return idx
        if 0 <= fallback < len(self._entries):
            return fallback
        return -1

    def _entry_from_raw(self, raw: dict[str, Any]) -> _Entry:
        agg_id = str(raw.get("agg_id") or raw.get("id") or "")
        version = int(raw.get("version") or 0)
        row = raw.get("row") if isinstance(raw.get("row"), dict) else raw
        if not agg_id and isinstance(row, dict):
            agg_id = str(row.get("id") or "")
        return _Entry(
            agg_id=agg_id,
            version=version,
            row=copy.deepcopy(row),
            cursor=copy.deepcopy(raw.get("cursor")) if isinstance(raw.get("cursor"), dict) else None,
        )

    def apply(self, delta: LiveDelta) -> bool:
        """Applies one LiveDelta and reports whether the visible window changed."""
        if delta.stream_id:
            self.last_event_id = delta.stream_id

        agg_id = delta.agg_id or (str(delta.row.get("id") or "") if isinstance(delta.row, dict) else "")
        op = delta.op
        if op == "snapshot":
            items = delta.rows if delta.rows is not None else []
            self._entries = [self._entry_from_raw(item) for item in items]
            return True

        if op == "reset":
            self._entries = []
            return True

        if op in ("enter", "match"):
            existing_idx = self._index_of(agg_id)
            if existing_idx >= 0:
                existing = self._entries[existing_idx]
                if existing.version > 0 and delta.version > 0 and existing.version >= delta.version:
                    return False
                self._entries.pop(existing_idx)
            row = copy.deepcopy(delta.row) if delta.row is not None else {"id": agg_id}
            entry = _Entry(
                agg_id=agg_id or str(row.get("id") or ""),
                version=delta.version,
                row=row,
                cursor=copy.deepcopy(delta.cursor) if delta.cursor is not None else None,
            )
            pos = _clamp(delta.new_index if delta.new_index >= 0 else len(self._entries), len(self._entries))
            self._entries.insert(pos, entry)
            return True

        if op in ("leave", "unmatch"):
            idx = self._index_of(agg_id, delta.old_index)
            if idx < 0:
                return False
            self._entries.pop(idx)
            return True

        if op == "move":
            idx = self._index_of(agg_id, delta.old_index)
            if idx < 0:
                return False
            entry = self._entries[idx]
            if entry.version > 0 and delta.version > 0 and entry.version > delta.version:
                return False
            if delta.row is not None:
                entry.row = copy.deepcopy(delta.row)
            elif delta.changes:
                entry.row = {**entry.row, **copy.deepcopy(delta.changes)}
            if delta.version > 0:
                entry.version = delta.version
            if delta.cursor is not None:
                entry.cursor = copy.deepcopy(delta.cursor)
            self._entries.pop(idx)
            pos = _clamp(delta.new_index if delta.new_index >= 0 else len(self._entries), len(self._entries))
            self._entries.insert(pos, entry)
            return True

        if op == "update":
            idx = self._index_of(agg_id, delta.old_index)
            if idx < 0:
                return False
            entry = self._entries[idx]
            if entry.version > 0 and delta.version > 0 and entry.version > delta.version:
                return False
            if delta.row is not None:
                entry.row = copy.deepcopy(delta.row)
            elif delta.changes:
                entry.row = {**entry.row, **copy.deepcopy(delta.changes)}
            else:
                return False
            if delta.version > 0:
                entry.version = delta.version
            if delta.cursor is not None:
                entry.cursor = copy.deepcopy(delta.cursor)
            return True

        return False


def iter_sse_events(lines: Iterable[bytes | str]) -> Iterator[LiveDelta]:
    """Parses raw SSE byte/text lines into LiveDelta frames."""
    event_id = ""
    event_name = ""
    data_lines: list[str] = []

    def flush() -> LiveDelta | None:
        nonlocal event_id, event_name, data_lines
        if not data_lines:
            event_id = ""
            event_name = ""
            return None
        raw = "\n".join(data_lines)
        cur_id, cur_event = event_id, event_name
        event_id = ""
        event_name = ""
        data_lines = []
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            return None
        return LiveDelta.from_dict(payload, event=cur_event, event_id=cur_id)

    for raw_line in lines:
        line = raw_line.decode("utf-8") if isinstance(raw_line, (bytes, bytearray)) else raw_line
        line = line.rstrip("\r\n")
        if line == "":
            delta = flush()
            if delta is not None:
                yield delta
            continue
        if line.startswith(":"):
            continue
        field, sep, value = line.partition(":")
        if not sep:
            continue
        if value.startswith(" "):
            value = value[1:]
        if field == "id":
            event_id = value
        elif field == "event":
            event_name = value
        elif field == "data":
            data_lines.append(value)

    tail = flush()
    if tail is not None:
        yield tail

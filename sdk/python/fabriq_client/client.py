"""Stdlib-only HTTP JSON and SSE client for the Fabriq gateway."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any, Iterator, Sequence

from .live import LiveWindow, iter_sse_events
from .models import (
    Command,
    CommandResult,
    ContextPack,
    FabriqError,
    GetResponse,
    ListQuery,
    ListResponse,
    LiveDelta,
    RecallRequest,
    RegroundDelta,
)

HEADER_BOOKMARK = "X-Fabriq-Bookmark"


class FabriqClient:
    """Zero-dependency HTTP client for Fabriq's /api/v1 gateway."""

    def __init__(
        self,
        base_url: str,
        *,
        bearer_token: str | None = None,
        tenant_id: str | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 30.0,
        bookmark: str | None = None,
        opener: Any = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.bearer_token = bearer_token
        self.tenant_id = tenant_id
        self._headers = dict(headers or {})
        self.timeout = timeout
        self.bookmark = bookmark
        self._opener = opener if opener is not None else urllib.request.build_opener()

    def _build_headers(
        self,
        *,
        accept: str = "application/json",
        bookmark: str | None = None,
        last_event_id: str | None = None,
    ) -> dict[str, str]:
        hdrs = dict(self._headers)
        if self.bearer_token:
            hdrs["Authorization"] = f"Bearer {self.bearer_token}"
        if self.tenant_id:
            hdrs["X-Tenant-ID"] = self.tenant_id
        effective_bm = bookmark if bookmark is not None else self.bookmark
        if effective_bm:
            hdrs[HEADER_BOOKMARK] = effective_bm
        if last_event_id:
            hdrs["Last-Event-ID"] = last_event_id
        hdrs["Content-Type"] = "application/json"
        hdrs["Accept"] = accept
        return hdrs

    def _record_bookmark(self, response_headers: Any) -> str:
        bm = response_headers.get(HEADER_BOOKMARK) if response_headers is not None else None
        if bm:
            self.bookmark = bm
            return str(bm)
        return self.bookmark or ""

    def _parse_error(self, err: urllib.error.HTTPError) -> FabriqError:
        raw = err.read() if err.fp is not None else b""
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except (ValueError, UnicodeDecodeError):
            payload = {}
        inner = payload.get("error") if isinstance(payload, dict) else None
        if isinstance(inner, dict):
            return FabriqError(
                status=err.code,
                code=str(inner.get("code", "internal")),
                message=str(inner.get("message", err.reason)),
                entity=str(inner.get("entity", "")),
                id=str(inner.get("id", "")),
                op=str(inner.get("op", "")),
                retryable=bool(inner.get("retryable", False)),
                meta=inner.get("meta") if isinstance(inner.get("meta"), dict) else None,
            )
        return FabriqError(status=err.code, code="internal", message=str(err.reason))

    def _post_json(
        self,
        path: str,
        body: dict[str, Any],
        *,
        bookmark: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        url = f"{self.base_url}{path}"
        data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            headers=self._build_headers(bookmark=bookmark),
            method="POST",
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                raw = resp.read()
                bm = self._record_bookmark(resp.headers)
        except urllib.error.HTTPError as exc:
            raise self._parse_error(exc) from exc
        parsed = json.loads(raw.decode("utf-8")) if raw else {}
        return parsed, bm

    def exec(self, command: Command | dict[str, Any], *, bookmark: str | None = None) -> CommandResult:
        """Executes a single write command via POST /api/v1/exec."""
        payload = command.to_dict() if isinstance(command, Command) else dict(command)
        data, bm = self._post_json("/api/v1/exec", payload, bookmark=bookmark)
        if not data.get("bookmark") and bm:
            data["bookmark"] = bm
        result = CommandResult.from_dict(data)
        if result.bookmark:
            self.bookmark = result.bookmark
        return result

    def exec_batch(
        self,
        commands: Sequence[Command | dict[str, Any]],
        *,
        bookmark: str | None = None,
    ) -> list[CommandResult]:
        """Executes a transactional batch via POST /api/v1/exec-batch."""
        encoded = [cmd.to_dict() if isinstance(cmd, Command) else dict(cmd) for cmd in commands]
        data, bm = self._post_json("/api/v1/exec-batch", {"commands": encoded}, bookmark=bookmark)
        results = [CommandResult.from_dict(item) for item in data.get("results") or []]
        if data.get("bookmark"):
            self.bookmark = str(data["bookmark"])
        elif bm:
            self.bookmark = bm
        return results

    def get(self, entity: str, id: str, *, bookmark: str | None = None) -> GetResponse:
        """Fetches one entity row via POST /api/v1/query/get."""
        data, bm = self._post_json("/api/v1/query/get", {"entity": entity, "id": id}, bookmark=bookmark)
        return GetResponse(
            entity=str(data.get("entity", entity)),
            id=str(data.get("id", id)),
            row=data.get("row") if isinstance(data.get("row"), dict) else {},
            bookmark=bm,
        )

    def list(self, query: ListQuery | dict[str, Any], *, bookmark: str | None = None) -> ListResponse:
        """Lists filtered entity rows via POST /api/v1/query/list."""
        payload = query.to_dict() if isinstance(query, ListQuery) else dict(query)
        data, bm = self._post_json("/api/v1/query/list", payload, bookmark=bookmark)
        rows = list(data.get("rows") or [])
        return ListResponse(
            entity=str(data.get("entity", payload.get("entity", ""))),
            rows=rows,
            count=int(data.get("count", len(rows))),
            bookmark=bm,
        )

    def recall(self, request: RecallRequest | dict[str, Any], *, bookmark: str | None = None) -> ContextPack:
        """Runs hybrid recall via POST /api/v1/recall."""
        payload = request.to_dict() if isinstance(request, RecallRequest) else dict(request)
        data, bm = self._post_json("/api/v1/recall", payload, bookmark=bookmark)
        return ContextPack.from_dict(data, bookmark=bm)

    def reground(
        self,
        *,
        cursor: str = "",
        scope: str = "",
        budget: int = 0,
        bookmark: str | None = None,
    ) -> RegroundDelta:
        """Computes an incremental Merkle-diff context delta via POST /api/v1/reground."""
        payload: dict[str, Any] = {}
        if cursor:
            payload["cursor"] = cursor
        if scope:
            payload["scope"] = scope
        if budget > 0:
            payload["budget"] = budget
        data, _ = self._post_json("/api/v1/reground", payload, bookmark=bookmark)
        return RegroundDelta.from_dict(data)

    def subscribe_sse(
        self,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        last_event_id: str | None = None,
        bookmark: str | None = None,
        window: LiveWindow | None = None,
    ) -> Iterator[LiveDelta]:
        """Streams SSE deltas, sends Last-Event-ID on resume, and updates window if provided."""
        url = f"{self.base_url}{path}"
        resume_id = last_event_id if last_event_id is not None else (window.last_event_id if window else None)
        data = json.dumps(body).encode("utf-8") if body is not None else None
        method = "POST" if data is not None else "GET"
        req = urllib.request.Request(
            url,
            data=data,
            headers=self._build_headers(
                accept="text/event-stream",
                bookmark=bookmark,
                last_event_id=resume_id,
            ),
            method=method,
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                self._record_bookmark(resp.headers)
                for delta in iter_sse_events(resp):
                    if window is not None:
                        window.apply(delta)
                    yield delta
        except urllib.error.HTTPError as exc:
            raise self._parse_error(exc) from exc

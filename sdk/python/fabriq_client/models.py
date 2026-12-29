"""Data models and structured errors for the Fabriq Python SDK."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class Command:
    """One aggregate write sent to POST /api/v1/exec."""

    entity: str
    op: str
    agg_id: str | None = None
    payload: dict[str, Any] | None = None
    patch: dict[str, Any] | None = None
    expected_version: int | None = None
    skip_type_check: bool = False
    idempotency_key: str | None = None
    actor_id: str | None = None
    causation_id: str | None = None
    correlation_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        body: dict[str, Any] = {"entity": self.entity, "op": self.op}
        if self.agg_id is not None:
            body["agg_id"] = self.agg_id
        if self.payload is not None:
            body["payload"] = self.payload
        if self.patch is not None:
            body["patch"] = self.patch
        if self.expected_version is not None:
            body["expected_version"] = self.expected_version
        if self.skip_type_check:
            body["skip_type_check"] = True
        if self.idempotency_key is not None:
            body["idempotency_key"] = self.idempotency_key
        if self.actor_id is not None:
            body["actor_id"] = self.actor_id
        if self.causation_id is not None:
            body["causation_id"] = self.causation_id
        if self.correlation_id is not None:
            body["correlation_id"] = self.correlation_id
        return body


@dataclass(frozen=True)
class CommandResult:
    """Result returned by POST /api/v1/exec and items in exec-batch."""

    agg_id: str
    version: int
    event_id: str
    bookmark: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CommandResult:
        return cls(
            agg_id=str(data.get("agg_id", "")),
            version=int(data.get("version", 0)),
            event_id=str(data.get("event_id", "")),
            bookmark=str(data.get("bookmark", "")),
        )


@dataclass(frozen=True)
class FilterCond:
    """Engine-neutral predicate matching Fabriq's structured query filter."""

    column: str = ""
    op: str = ""
    value: Any = None
    or_conds: list[FilterCond] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        if self.or_conds:
            return {"or": [c.to_dict() for c in self.or_conds]}
        out: dict[str, Any] = {"column": self.column, "op": self.op}
        if self.value is not None:
            out["value"] = self.value
        return out


@dataclass(frozen=True)
class ListQuery:
    """Structured query sent to POST /api/v1/query/list."""

    entity: str
    where: list[FilterCond] = field(default_factory=list)
    order_by: str = ""
    limit: int = 0
    offset: int = 0

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"entity": self.entity}
        if self.where:
            out["where"] = [c.to_dict() for c in self.where]
        if self.order_by:
            out["order_by"] = self.order_by
        if self.limit > 0:
            out["limit"] = self.limit
        if self.offset > 0:
            out["offset"] = self.offset
        return out


@dataclass(frozen=True)
class GetResponse:
    """Response returned by POST /api/v1/query/get."""

    entity: str
    id: str
    row: dict[str, Any]
    bookmark: str = ""


@dataclass(frozen=True)
class ListResponse:
    """Response returned by POST /api/v1/query/list."""

    entity: str
    rows: list[dict[str, Any]]
    count: int
    bookmark: str = ""


@dataclass(frozen=True)
class RecallRequest:
    """Input payload for POST /api/v1/recall."""

    query: str
    entities: list[str] = field(default_factory=list)
    budget: int = 0
    k: int = 0
    hops: int = 0
    filters: list[FilterCond] = field(default_factory=list)
    altitude: int | str = 0
    format: str = ""
    explain: bool = False

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"query": self.query}
        if self.entities:
            out["entities"] = list(self.entities)
        if self.budget > 0:
            out["budget"] = self.budget
        if self.k > 0:
            out["k"] = self.k
        if self.hops > 0:
            out["hops"] = self.hops
        if self.filters:
            out["filters"] = [f.to_dict() for f in self.filters]
        if self.altitude:
            out["altitude"] = self.altitude
        if self.format:
            out["format"] = self.format
        if self.explain:
            out["explain"] = True
        return out


@dataclass(frozen=True)
class ContextItem:
    """One hydrated row inside a Recall ContextPack."""

    entity: str
    id: str
    row: Any
    score: float
    source: list[str]
    tokens: int
    explain: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ContextItem:
        return cls(
            entity=str(data.get("entity", "")),
            id=str(data.get("id", "")),
            row=data.get("row"),
            score=float(data.get("score", 0.0)),
            source=[str(s) for s in data.get("source") or []],
            tokens=int(data.get("tokens", 0)),
            explain=data.get("explain") if isinstance(data.get("explain"), dict) else None,
        )


@dataclass(frozen=True)
class ContextPack:
    """Token-budgeted recall result returned by POST /api/v1/recall."""

    items: list[ContextItem]
    omitted: int
    tokens: int
    warnings: list[str] = field(default_factory=list)
    bookmark: str = ""
    formatted: str = ""
    explanation: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any], bookmark: str = "") -> ContextPack:
        return cls(
            items=[ContextItem.from_dict(it) for it in data.get("items") or []],
            omitted=int(data.get("omitted", 0)),
            tokens=int(data.get("tokens", 0)),
            warnings=[str(w) for w in data.get("warnings") or []],
            bookmark=bookmark,
            formatted=str(data.get("formatted", "")),
            explanation=data.get("explanation") if isinstance(data.get("explanation"), dict) else None,
        )


@dataclass(frozen=True)
class DigestDelta:
    """One new or modified digest node returned by POST /api/v1/reground."""

    node: dict[str, Any]
    summary: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DigestDelta:
        return cls(
            node=dict(data.get("node") or {}),
            summary=str(data.get("summary", "")),
        )


@dataclass(frozen=True)
class RegroundDelta:
    """Incremental Merkle-diff response returned by POST /api/v1/reground."""

    changed: list[DigestDelta]
    deleted: list[str]
    unchanged: int
    tokens: int
    omitted: int
    next_cursor: str
    markdown: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RegroundDelta:
        return cls(
            changed=[DigestDelta.from_dict(it) for it in data.get("changed") or []],
            deleted=[str(d) for d in data.get("deleted") or []],
            unchanged=int(data.get("unchanged", 0)),
            tokens=int(data.get("tokens", 0)),
            omitted=int(data.get("omitted", 0)),
            next_cursor=str(data.get("nextCursor", data.get("next_cursor", ""))),
            markdown=str(data.get("markdown", "")),
        )


@dataclass(frozen=True)
class LiveDelta:
    """One snapshot or incremental live-query frame."""

    op: str
    agg_id: str = ""
    version: int = 0
    row: dict[str, Any] | None = None
    rows: list[dict[str, Any]] | None = None
    old_index: int = -1
    new_index: int = -1
    cursor: dict[str, Any] | None = None
    stream_id: str = ""
    changes: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any], *, event: str = "", event_id: str = "") -> LiveDelta:
        op = str(data.get("op") or data.get("type") or event or "")
        return cls(
            op=op,
            agg_id=str(data.get("agg_id") or data.get("id") or ""),
            version=int(data.get("version") or 0),
            row=data.get("row"),
            rows=data.get("rows"),
            old_index=int(data.get("old_index", data.get("oldIndex", -1))),
            new_index=int(data.get("new_index", data.get("newIndex", -1))),
            cursor=data.get("cursor"),
            stream_id=str(event_id or data.get("stream_id") or ""),
            changes=data.get("changes"),
        )


class FabriqError(Exception):
    """Structured error raised when the Fabriq HTTP gateway returns non-2xx."""

    def __init__(
        self,
        *,
        status: int,
        code: str,
        message: str,
        entity: str = "",
        id: str = "",
        op: str = "",
        retryable: bool = False,
        meta: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(f"fabriq {status} ({code}): {message}")
        self.status = status
        self.code = code
        self.message = message
        self.entity = entity
        self.id = id
        self.op = op
        self.retryable = retryable
        self.meta = dict(meta or {})

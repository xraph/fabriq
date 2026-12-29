from __future__ import annotations

import io
import json
import sys
import unittest
from email.message import Message
from pathlib import Path
from urllib.error import HTTPError

_SDK_ROOT = str(Path(__file__).resolve().parents[1])
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from fabriq_client import (
    Command,
    FabriqClient,
    FabriqError,
    FilterCond,
    ListQuery,
    LiveDelta,
    LiveWindow,
    RecallRequest,
    iter_sse_events,
)


class _FakeHTTPResponse:
    def __init__(self, body: bytes, status: int = 200, headers: dict[str, str] | None = None) -> None:
        self._buf = io.BytesIO(body)
        self.status = status
        msg = Message()
        for k, v in (headers or {}).items():
            msg[k] = v
        self.headers = msg

    def read(self, size: int = -1) -> bytes:
        return self._buf.read(size)

    def readline(self, size: int = -1) -> bytes:
        return self._buf.readline(size)

    def __iter__(self):
        return iter(self._buf)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self._buf.close()
        return False


class _RecordingOpener:
    def __init__(self, responses: list[_FakeHTTPResponse | Exception]) -> None:
        self.responses = list(responses)
        self.requests: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def open(self, req, timeout=None):
        headers = {k.lower(): v for k, v in req.header_items()}
        self.requests.append((req.get_method(), req.full_url, headers, req.data))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class LiveWindowTests(unittest.TestCase):
    def test_snapshot_enter_move_update_leave_reset(self) -> None:
        win = LiveWindow()

        win.apply(
            LiveDelta(
                op="snapshot",
                stream_id="s-10",
                rows=[
                    {"agg_id": "a", "version": 1, "row": {"id": "a", "rank": 1}},
                    {"agg_id": "b", "version": 1, "row": {"id": "b", "rank": 2}},
                ],
            )
        )
        self.assertEqual([r["id"] for r in win.rows], ["a", "b"])
        self.assertEqual(win.last_event_id, "s-10")

        # Enter at index 1 pushes b to index 2.
        win.apply(
            LiveDelta(
                op="enter",
                agg_id="c",
                version=1,
                new_index=1,
                row={"id": "c", "rank": 1.5},
                stream_id="s-11",
            )
        )
        self.assertEqual([r["id"] for r in win.rows], ["a", "c", "b"])
        self.assertEqual(win.last_event_id, "s-11")

        # Duplicate enter at same version is idempotent.
        changed = win.apply(
            LiveDelta(
                op="enter",
                agg_id="c",
                version=1,
                new_index=0,
                row={"id": "c", "rank": 1.5},
                stream_id="s-11",
            )
        )
        self.assertFalse(changed)
        self.assertEqual([r["id"] for r in win.rows], ["a", "c", "b"])

        # Move b from 2 to 0 with newer version.
        win.apply(
            LiveDelta(
                op="move",
                agg_id="b",
                version=2,
                old_index=2,
                new_index=0,
                row={"id": "b", "rank": 0},
                stream_id="s-12",
            )
        )
        self.assertEqual([r["id"] for r in win.rows], ["b", "a", "c"])

        # Stale update (version 1 < 2) must be ignored.
        self.assertFalse(
            win.apply(
                LiveDelta(
                    op="update",
                    agg_id="b",
                    version=1,
                    row={"id": "b", "rank": 999},
                    stream_id="s-13",
                )
            )
        )
        self.assertEqual(win.rows[0]["rank"], 0)
        self.assertEqual(win.last_event_id, "s-13")

        # Additive field-delta update when row is omitted.
        self.assertTrue(
            win.apply(
                LiveDelta(
                    op="update",
                    agg_id="b",
                    version=3,
                    changes={"rank": -1},
                    stream_id="s-14",
                )
            )
        )
        self.assertEqual(win.rows[0]["rank"], -1)

        # Leave removes a.
        win.apply(LiveDelta(op="leave", agg_id="a", stream_id="s-15"))
        self.assertEqual([r["id"] for r in win.rows], ["b", "c"])

        # Reset clears everything.
        win.apply(LiveDelta(op="reset", stream_id="s-16"))
        self.assertEqual(win.rows, [])
        self.assertEqual(win.last_event_id, "s-16")

        # Returned rows are decoupled copies.
        snapshot = win.rows
        snapshot.append({"id": "ghost"})
        self.assertEqual(win.rows, [])

    def test_iter_sse_events_ignores_comments_and_tracks_ids(self) -> None:
        raw_lines = [
            b": heartbeat\n",
            b"\n",
            b"id: evt-1\n",
            b"event: reset\n",
            b'data: {"op":"reset"}\n',
            b"\n",
            b"id: evt-2\n",
            b"event: enter\n",
            b'data: {"op":"enter","agg_id":"w1","version":1,"new_index":0,"row":{"id":"w1"}}\n',
            b"\n",
        ]
        deltas = list(iter_sse_events(raw_lines))
        self.assertEqual(len(deltas), 2)
        self.assertEqual(deltas[0].op, "reset")
        self.assertEqual(deltas[0].stream_id, "evt-1")
        self.assertEqual(deltas[1].op, "enter")
        self.assertEqual(deltas[1].agg_id, "w1")
        self.assertEqual(deltas[1].stream_id, "evt-2")


class FabriqClientTests(unittest.TestCase):
    def test_exec_batch_get_list_recall_and_bookmark_flow(self) -> None:
        opener = _RecordingOpener(
            [
                _FakeHTTPResponse(
                    json.dumps(
                        {
                            "agg_id": "w1",
                            "version": 1,
                            "event_id": "e1",
                            "bookmark": "bm-1",
                        }
                    ).encode(),
                    headers={"X-Fabriq-Bookmark": "bm-1"},
                ),
                _FakeHTTPResponse(
                    json.dumps(
                        {
                            "results": [
                                {"agg_id": "w2", "version": 1, "event_id": "e2", "bookmark": "bm-2"}
                            ],
                            "bookmark": "bm-2",
                        }
                    ).encode(),
                    headers={"X-Fabriq-Bookmark": "bm-2"},
                ),
                _FakeHTTPResponse(
                    json.dumps({"entity": "widget", "id": "w1", "row": {"id": "w1", "name": "Cog"}}).encode(),
                    headers={"X-Fabriq-Bookmark": "bm-2"},
                ),
                _FakeHTTPResponse(
                    json.dumps({"entity": "widget", "rows": [{"id": "w1", "name": "Cog"}], "count": 1}).encode(),
                    headers={"X-Fabriq-Bookmark": "bm-2"},
                ),
                _FakeHTTPResponse(
                    json.dumps(
                        {
                            "items": [
                                {
                                    "entity": "widget",
                                    "id": "w1",
                                    "row": {"id": "w1", "name": "Cog"},
                                    "score": 0.9,
                                    "source": ["search"],
                                    "tokens": 10,
                                }
                            ],
                            "omitted": 0,
                            "tokens": 10,
                            "warnings": [],
                        }
                    ).encode(),
                    headers={"X-Fabriq-Bookmark": "bm-2"},
                ),
            ]
        )

        client = FabriqClient(
            "http://fabriq.local/",
            bearer_token="tok-secret",
            tenant_id="tenant-a",
            opener=opener,
        )

        res = client.exec(Command(entity="widget", op="create", payload={"name": "Cog"}))
        self.assertEqual(res.agg_id, "w1")
        self.assertEqual(client.bookmark, "bm-1")

        batch = client.exec_batch([Command(entity="widget", op="create", payload={"name": "Gear"})])
        self.assertEqual(len(batch), 1)
        self.assertEqual(batch[0].agg_id, "w2")
        self.assertEqual(client.bookmark, "bm-2")
        # Second request carried bookmark from first response.
        self.assertEqual(opener.requests[1][2]["x-fabriq-bookmark"], "bm-1")
        self.assertEqual(opener.requests[1][2]["authorization"], "Bearer tok-secret")
        self.assertEqual(opener.requests[1][2]["x-tenant-id"], "tenant-a")

        got = client.get("widget", "w1")
        self.assertEqual(got.row["name"], "Cog")
        self.assertEqual(opener.requests[2][2]["x-fabriq-bookmark"], "bm-2")

        listed = client.list(
            ListQuery(
                entity="widget",
                where=[FilterCond(column="name", op="eq", value="Cog")],
                order_by="name ASC",
                limit=10,
            )
        )
        self.assertEqual(listed.count, 1)
        self.assertEqual(listed.rows[0]["id"], "w1")

        pack = client.recall(RecallRequest(query="cog", entities=["widget"], budget=500, k=5))
        self.assertEqual(len(pack.items), 1)
        self.assertEqual(pack.items[0].source, ["search"])

    def test_structured_error_raises_fabriq_error(self) -> None:
        err_body = json.dumps(
            {
                "error": {
                    "code": "version_conflict",
                    "message": "version mismatch",
                    "entity": "widget",
                    "id": "w1",
                    "retryable": False,
                }
            }
        ).encode()
        http_err = HTTPError(
            url="http://fabriq.local/api/v1/exec",
            code=409,
            msg="Conflict",
            hdrs=Message(),
            fp=io.BytesIO(err_body),
        )
        client = FabriqClient("http://fabriq.local", opener=_RecordingOpener([http_err]))
        with self.assertRaises(FabriqError) as ctx:
            client.exec(Command(entity="widget", op="update", agg_id="w1", payload={"name": "X"}))
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "version_conflict")
        self.assertEqual(ctx.exception.entity, "widget")
        self.assertEqual(ctx.exception.id, "w1")

    def test_subscribe_sse_sends_last_event_id_and_updates_window(self) -> None:
        stream = (
            b"id: s-2\n"
            b"event: enter\n"
            b'data: {"op":"enter","agg_id":"w2","version":2,"new_index":0,"row":{"id":"w2","name":"Pin"}}\n'
            b"\n"
        )
        opener = _RecordingOpener([_FakeHTTPResponse(stream, headers={"Content-Type": "text/event-stream"})])
        client = FabriqClient("http://fabriq.local", tenant_id="tenant-a", opener=opener)
        win = LiveWindow()

        deltas = list(
            client.subscribe_sse(
                "/api/v1/live",
                body={"entity": "widget"},
                last_event_id="s-1",
                window=win,
            )
        )
        self.assertEqual(len(deltas), 1)
        self.assertEqual(opener.requests[0][2]["last-event-id"], "s-1")
        self.assertEqual(win.last_event_id, "s-2")
        self.assertEqual(win.rows, [{"id": "w2", "name": "Pin"}])

    def test_patch_and_idempotency_serialization(self) -> None:
        cmd = Command(
            entity="widget",
            op="patch",
            agg_id="w1",
            patch={"name": "Beta"},
            idempotency_key="idem-1",
            actor_id="user-1",
            causation_id="cause-1",
            correlation_id="corr-1",
        )
        body = cmd.to_dict()
        self.assertEqual(
            body,
            {
                "entity": "widget",
                "op": "patch",
                "agg_id": "w1",
                "patch": {"name": "Beta"},
                "idempotency_key": "idem-1",
                "actor_id": "user-1",
                "causation_id": "cause-1",
                "correlation_id": "corr-1",
            },
        )

    def test_recall_explain_serialization_and_parsing(self) -> None:
        req = RecallRequest(query="pump", entities=["widget"], explain=True)
        self.assertEqual(req.to_dict(), {"query": "pump", "entities": ["widget"], "explain": True})

        opener = _RecordingOpener(
            [
                _FakeHTTPResponse(
                    json.dumps(
                        {
                            "items": [
                                {
                                    "entity": "widget",
                                    "id": "w1",
                                    "row": {"name": "Pump"},
                                    "score": 0.032,
                                    "source": ["search"],
                                    "tokens": 10,
                                    "explain": {"totalScore": 0.032, "channels": []},
                                }
                            ],
                            "omitted": 0,
                            "tokens": 10,
                            "warnings": [],
                            "explanation": {"rrfK": 60, "channels": []},
                        }
                    ).encode()
                )
            ]
        )
        client = FabriqClient("http://fabriq.local", tenant_id="tenant-a", opener=opener)
        pack = client.recall(req)
        sent = json.loads((opener.requests[0][3] or b"{}").decode())
        self.assertTrue(sent.get("explain"))
        self.assertEqual(pack.explanation, {"rrfK": 60, "channels": []})
        self.assertEqual(pack.items[0].explain, {"totalScore": 0.032, "channels": []})

    def test_recall_altitude_format_and_reground(self) -> None:
        req = RecallRequest(
            query="pump",
            entities=["widget"],
            altitude="foveated",
            format="markdown",
        )
        self.assertEqual(
            req.to_dict(),
            {
                "query": "pump",
                "entities": ["widget"],
                "altitude": "foveated",
                "format": "markdown",
            },
        )
        opener = _RecordingOpener(
            [
                _FakeHTTPResponse(
                    json.dumps(
                        {
                            "items": [],
                            "omitted": 0,
                            "tokens": 0,
                            "warnings": [],
                            "formatted": "## Authoritative Records\n- [widget:w1] name=Pump",
                        }
                    ).encode()
                ),
                _FakeHTTPResponse(
                    json.dumps(
                        {
                            "changed": [{"node": {"id": "digest:1:scope:site:s1", "level": 1}, "summary": "ok"}],
                            "deleted": ["digest:0:note:old"],
                            "unchanged": 2,
                            "tokens": 12,
                            "omitted": 0,
                            "nextCursor": "cur-2",
                            "markdown": "## Context Delta",
                        }
                    ).encode()
                ),
            ]
        )
        client = FabriqClient("http://fabriq.local", tenant_id="tenant-a", opener=opener)
        pack = client.recall(req)
        self.assertIn("## Authoritative Records", pack.formatted)

        delta = client.reground(cursor="cur-1", scope="s1", budget=500)
        self.assertEqual(delta.next_cursor, "cur-2")
        self.assertEqual(delta.unchanged, 2)
        self.assertEqual(delta.deleted, ["digest:0:note:old"])
        self.assertEqual(len(delta.changed), 1)
        sent = json.loads((opener.requests[1][3] or b"{}").decode())
        self.assertEqual(sent, {"cursor": "cur-1", "scope": "s1", "budget": 500})

    def test_duplicate_enter_with_row_id_only_deduplicates(self) -> None:
        win = LiveWindow()
        self.assertTrue(
            win.apply(LiveDelta(op="enter", version=1, new_index=0, row={"id": "r1", "name": "One"}))
        )
        # Duplicate enter omitting top-level agg_id must still match via row["id"].
        self.assertFalse(
            win.apply(LiveDelta(op="enter", version=1, new_index=0, row={"id": "r1", "name": "One"}))
        )
        self.assertEqual(len(win.rows), 1)
        self.assertEqual(win.rows[0]["id"], "r1")

        # Update and leave also resolve agg_id from row["id"] when top-level agg_id is empty.
        self.assertTrue(
            win.apply(LiveDelta(op="update", version=2, row={"id": "r1", "name": "Two"}))
        )
        self.assertEqual(win.rows[0]["name"], "Two")
        self.assertTrue(win.apply(LiveDelta(op="leave", row={"id": "r1"})))
        self.assertEqual(win.rows, [])

    def test_filter_cond_or_match_unmatch_and_sse_http_error(self) -> None:
        cond = FilterCond(
            or_conds=[
                FilterCond(column="colour", op="eq", value="red"),
                FilterCond(column="name", op="eq", value="Cog"),
            ]
        )
        self.assertEqual(
            cond.to_dict(),
            {
                "or": [
                    {"column": "colour", "op": "eq", "value": "red"},
                    {"column": "name", "op": "eq", "value": "Cog"},
                ]
            },
        )

        win = LiveWindow()
        self.assertTrue(win.apply(LiveDelta(op="match", agg_id="m1", version=1, row={"id": "m1"})))
        self.assertEqual([r["id"] for r in win.rows], ["m1"])
        self.assertTrue(win.apply(LiveDelta(op="unmatch", agg_id="m1")))
        self.assertEqual(win.rows, [])

        err_body = json.dumps(
            {"error": {"code": "unauthorized", "message": "missing tenant", "retryable": False}}
        ).encode()
        http_err = HTTPError(
            url="http://fabriq.local/api/v1/live",
            code=401,
            msg="Unauthorized",
            hdrs=Message(),
            fp=io.BytesIO(err_body),
        )
        client = FabriqClient("http://fabriq.local", opener=_RecordingOpener([http_err]))
        with self.assertRaises(FabriqError) as ctx:
            list(client.subscribe_sse("/api/v1/live", body={"entity": "widget"}))
        self.assertEqual(ctx.exception.status, 401)
        self.assertEqual(ctx.exception.code, "unauthorized")


if __name__ == "__main__":
    unittest.main()

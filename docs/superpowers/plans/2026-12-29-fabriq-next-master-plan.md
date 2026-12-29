# Fabriq Next — 8-Track Parallel Engineering Master Plan

**Date:** 2026-12-29
**Integration Branch:** `feat/fabriq-next` (branched from `fabriq` `5b9496a` and `fabriq-admin` `c697ca3`; `main` stays untouched)

This document is the single source of truth for the 8 parallel Fabriq Next engineering sessions. Every track runs in its own isolated git worktree under `.worktrees/<slug>`, follows strict TDD (`Red -> Green -> Refactor`), and touches only its assigned packages and migration slot so all 8 branches merge cleanly into `feat/fabriq-next`.

---

## Reserved Migration Slots (Zero Collisions)

Current highest migration in `migrations/module.go` is `0036_aggregate_retention.go` (`202610260036`).

| Session | Branch | Migration File | Version |
| --- | --- | --- | --- |
| Session 1 (`s1-pg-native`) | `feat/s1-pg-native` | `migrations/0037_pg_native_planes.go` | `202612290037` |
| Session 2 (`s2-schema-codegen`) | `feat/s2-schema-codegen` | *(none)* | — |
| Session 3 (`s3-executable-ontology`) | `feat/s3-executable-ontology` | `migrations/0038_command_idempotency.go` | `202612290038` |
| Session 4 (`s4-warden-dataplane`) | `feat/s4-warden-dataplane` | *(none)* | — |
| Session 5 (`s5-polyglot-clients`) | `feat/s5-polyglot-clients` | *(none)* | — |
| Session 6 (`s6-relations-timetravel`) | `feat/s6-relations-timetravel` | `migrations/0039_history_and_branches.go` | `202612290039` |
| Session 7 (`s7-reactors-relay`) | `feat/s7-reactors-relay` | `migrations/0040_reactors_dlq.go` | `202612290040` |
| Session 8 (`s8-lineage-bench`) | `feat/s8-lineage-bench` | *(none)* | — |

---

## Disjoint Package & File Ownership Matrix

### Session 1 — Postgres-Only Full-Fabric Mode & `fabriq dev` (`s1-pg-native`)
- **Worktree:** `/Users/xraph/Work/TwinOS/fabriq/.worktrees/s1-pg-native`
- **Branch:** `feat/s1-pg-native`
- **Scope:**
  - NEW `adapters/pgstream/` (`publisher.go`, `tailer.go`, `source.go`, `stream_test.go`) implementing `event.Publisher`, `subscribe.Tailer`, and `projection.Source` over Postgres (`fabriq_pg_streams` + `fabriq_pg_consumer_offsets` + `LISTEN/NOTIFY` with cursor poll fallback).
  - NEW `adapters/pgsearch/` (`adapter.go`, `filter.go`, `mutate.go`, `search_test.go`) implementing `query.SearchQuerier` and `projection.Sink` (`DocIndex`, `DocDeindex`) using Postgres `tsvector` (`websearch_to_tsquery` + `ts_rank_cd`) and JSONB `query.Where` filtering.
  - NEW `adapters/pggraph/` (`adapter.go`, `cypher_subset.go`, `mutate.go`, `graph_test.go`) implementing `query.GraphQuerier` and `projection.Sink` (`NodeUpsert`, `EdgeUpsert`, `NodeDelete`, `EdgeDelete`, `RelUpsert`, `RelDelete`) over `fabriq_pg_graph_nodes` & `fabriq_pg_graph_edges` with recursive CTE traversals and `TraverseAndHydrate`.
  - EDIT `config.go` (`PostgresConfig.NativeFallback bool`) & `open.go` (wire `pgstream`, `pgsearch`, `pggraph` when `NativeFallback` is enabled and Redis/FalkorDB/Elasticsearch are unset).
  - NEW `migrations/0037_pg_native_planes.go` (+ register in `migrations/module.go`).
  - NEW `cmd/fabriq/dev.go` + `cmd/fabriq/dev_test.go` (`fabriq dev` local single-DSN worker + admin server mode).
- **Do not touch:** `core/`, `adapters/postgres/tx.go`, `adapters/postgres/relay.go`, `migrations/0038..0040`.

### Session 2 — Spec-to-Migration Diffing & Typed Codegen (`s2-schema-codegen`)
- **Worktree:** `/Users/xraph/Work/TwinOS/fabriq/.worktrees/s2-schema-codegen`
- **Branch:** `feat/s2-schema-codegen`
- **Scope:**
  - NEW `core/schemadiff/` (`model.go`, `from_registry.go`, `diff.go`, `safety.go`, `render_migration.go`, `diff_test.go`) — pure core package (zero driver imports) converting `*registry.Registry` to `DesiredSchema`, diffing against `ActualSchema`, enforcing expand/migrate/contract safety classification, and rendering Grove Go migration files.
  - NEW `core/schemagen/` (`gen.go`, `gen_test.go`) — generates `gofmt`-clean typed entity field descriptors, typed `query.Cond` builders, and typed `command.Command` constructors from registered models.
  - NEW `adapters/postgres/schema_snapshot.go` + `schema_snapshot_test.go` — reads Postgres `information_schema`, `pg_indexes`, and RLS flags into `schemadiff.ActualSchema`.
  - NEW `cmd/fabriq/schema.go` + `cmd/fabriq/schema_test.go` (`fabriq schema diff` and `fabriq schema gen` commands wired in `cmd/fabriq/main.go`).
- **Do not touch:** `core/event/`, `core/command/`, `core/query/`, `migrations/`.

### Session 3 — Executable Ontology: `OpPatch`, Idempotency, Bookmarks & `Simulate` (`s3-executable-ontology`)
- **Worktree:** `/Users/xraph/Work/TwinOS/fabriq/.worktrees/s3-executable-ontology`
- **Branch:** `feat/s3-executable-ontology`
- **Scope:**
  - EDIT `core/event/event.go` + `event_test.go`: add `ChangedFields []string`, `ActorID string`, `CausationID string`, `CorrelationID string` (`json:",omitempty"`) and `Envelope.TouchesAny(fields []string) bool`.
  - EDIT `core/command/command.go`, `core/command/executor.go` + NEW `core/command/patch.go`, `core/command/idempotency.go`, `core/command/bookmark.go`, `core/command/action.go` (+ `*_test.go`):
    - `OpPatch` (`Patch map[string]any` validated against `EntitySpec`, rejecting `id`/`tenant_id`/`version`, merging onto `CurrentRow` inside `Tx`, emitting `ChangedFields` on `event.Envelope`).
    - `IdempotencyKey`, `ActorID`, `CausationID`, `CorrelationID` on `Command`, deduplicated atomically via optional `IdempotencyTx` interface on `Tx` (returning cached `Result` on match or `fabriqerr.ErrConflict`-compatible `IdempotencyConflictError` on payload hash mismatch).
    - `Bookmark` opaque base64url causal watermark stamped on `command.Result.Bookmark` + `WithBookmark(ctx, token)` / `BookmarkFromContext(ctx)`.
    - `ActionSpec` & `ActionRegistry` + `Executor.Simulate(ctx, cmds)` / `Executor.SimulateAction(ctx, name, input)` returning `SimulationResult` (`Diffs`, `Events`, `ValidationErrors`) using a dry-run rollback sentinel inside `InTenantTx` so zero rows commit.
  - EDIT `adapters/postgres/tx.go` + NEW `adapters/postgres/patch_idempotency.go` (+ tests) + NEW `migrations/0038_command_idempotency.go` (+ register in `migrations/module.go`).
  - EDIT `forgeext/embedworker.go`, `forgeext/distillworker.go`, and `forgeext/agentmcp/` (+ tests): skip embedding/distillation when `!env.TouchesAny(...)` and expose registered `ActionSpec`s (and `.simulate`) as MCP tools.
- **Do not touch:** `adapters/postgres/relay.go`, `migrations/0037`, `migrations/0039`, `migrations/0040`.

### Session 4 — Warden Data-Plane Predicate Pushdown (`s4-warden-dataplane`)
- **Worktree:** `/Users/xraph/Work/TwinOS/fabriq/.worktrees/s4-warden-dataplane`
- **Branch:** `feat/s4-warden-dataplane`
- **Scope:**
  - NEW `core/policy/` (`policy.go`, `guard.go`, `policy_test.go`) — pure core package defining `RowPolicy` (`AuthorizeRead` -> `Decision{AllowAll, DenyAll, Filter query.Where, AllowedIDs}`, `AuthorizeWrite`) and `policy.Wrap(f query.Fabric, reg *registry.Registry, pol RowPolicy) query.Fabric` enforcing row/scope visibility across `Exec`, `ExecBatch`, `Relational`, `Search`, `Vector`, `Graph`, `LiveQuery`, and transitively `agent.Toolkit.Recall`.
  - NEW `adapters/wardenauthz/dataplane.go` + `dataplane_test.go` — implements `policy.RowPolicy` over `*warden.Engine` with fail-closed semantics, subject extraction, tenant-admin shortcut, and attribute/scope-to-`query.Where` predicate compilation.
- **Note:** `adapters/wardenauthz` is a separate Go module (`cd adapters/wardenauthz && GOWORK=off go test ./...`).
- **Do not touch:** `core/command/`, `core/query/`, `migrations/`.

### Session 5 — Polyglot SDKs & HTTP Gateway (`s5-polyglot-clients` + `s5-client-sdk`)
- **Worktrees:**
  - `/Users/xraph/Work/TwinOS/fabriq/.worktrees/s5-polyglot-clients` (`feat/s5-polyglot-clients`)
  - `/Users/xraph/Work/TwinOS/fabriq-admin/.worktrees/s5-client-sdk` (`feat/s5-client-sdk`)
- **Scope (fabriq):**
  - NEW `gateway/httpapi.go` + `gateway/httpapi_test.go` — application-facing HTTP JSON gateway handlers (`POST /api/v1/exec`, `POST /api/v1/exec-batch`, `POST /api/v1/query/get`, `POST /api/v1/query/list`, `POST /api/v1/recall`) propagating tenant context and echoing `X-Fabriq-Bookmark`.
  - NEW `sdk/python/` (`pyproject.toml`, `fabriq_client/__init__.py`, `fabriq_client/models.py`, `fabriq_client/live.py`, `fabriq_client/client.py`, `tests/test_client.py`) — zero-required-dep Python 3 client + deterministic `LiveWindow` delta reducer (`snapshot`/`enter`/`leave`/`move`/`update`/`reset`), verified via `python3 -m unittest`.
- **Scope (fabriq-admin):**
  - NEW `packages/client/` (`@fabriq-ai/client`: `src/window.ts`, `src/optimistic.ts`, `src/storage.ts`, `src/client.ts`, `src/index.ts`, `test/client.test.ts`) — deterministic client-side `LiveQuery` window reducer, `(aggId, version)` optimistic mutation overlay, IndexedDB/memory offline cache adapter, `Last-Event-ID` catch-up, verified via `node --test`.
  - NEW `packages/react/` (`@fabriq-ai/react`: `src/index.ts`, `src/hooks.ts`) — `useLiveQuery`, `useCommand`, `useRecall` over `useSyncExternalStore`.
- **Do not touch:** `core/`, `adapters/`, `migrations/`, `plugins/`.

### Session 6 — Preloading, Live Aggregations & Time-Travel/Branching (`s6-relations-timetravel`)
- **Worktree:** `/Users/xraph/Work/TwinOS/fabriq/.worktrees/s6-relations-timetravel`
- **Branch:** `feat/s6-relations-timetravel`
- **Scope:**
  - NEW `core/query/preload.go` + `preload_test.go` — batched zero-N+1 relation loader derived from `EntitySpec.Edges` (`Preload` / `Repo[T]` relation hydration via `GetMany`).
  - NEW `core/livequery/aggregate.go` + `aggregate_test.go` — incremental `LiveAggregateEngine` maintaining grouped `COUNT`, `SUM`, `MIN`, `MAX`, `AVG` buckets over entity change streams and emitting `AggregateDelta` updates.
  - NEW `core/history/` (`history.go`, `branch.go`, `history_test.go`) — `HistoryStore` port, `LifecycleHook` recording opt-in aggregate versions, `GetAsOfVersion` / `GetAsOfTime`, and copy-on-write `BranchedRelationalQuerier` (`ForkTenant`) falling back to parent `AsOf(forkedAt)` for untouched aggregates.
  - NEW `adapters/postgres/history.go` + `history_test.go` + NEW `migrations/0039_history_and_branches.go` (+ register in `migrations/module.go`).
- **Do not touch:** `core/command/`, `core/event/`, `adapters/postgres/tx.go`, `migrations/0037`, `migrations/0038`, `migrations/0040`.

### Session 7 — Durable Domain Reactors, DLQ & Coalesced Relay (`s7-reactors-relay`)
- **Worktree:** `/Users/xraph/Work/TwinOS/fabriq/.worktrees/s7-reactors-relay`
- **Branch:** `feat/s7-reactors-relay`
- **Scope:**
  - NEW `core/reactor/` (`spec.go`, `runner.go`, `dlq.go`, `saga.go`, `reactor_test.go`) — durable event reactors & compensating sagas over `projection.Source` with `ReceiptStore` deduplication, exponential backoff retries, non-blocking `DLQStore` parking, and `ReplayDLQ`.
  - NEW `adapters/postgres/reactor_store.go` + `reactor_store_test.go` + NEW `migrations/0040_reactors_dlq.go` (+ register in `migrations/module.go`).
  - NEW `adapters/postgres/notify_coalescer.go` + `notify_coalescer_test.go` & EDIT `adapters/postgres/relay.go` — adaptive `pg_notify` burst coalescing (eliminating Postgres `AsyncQueueLock` serialization at high TPS while preserving immediate low-QPS wakeups) and pipelined relay drain metrics. (Do NOT edit `adapters/postgres/tx.go`, owned by Session 3; expose `Coalescer` cleanly in `notify_coalescer.go` + `relay.go` + `adapter.go`.)
  - NEW `forgeext/adminapi/reactors.go` + `reactors_test.go` (`/admin/reactors`, `/admin/reactors/{name}/dlq`, `POST /admin/reactors/{name}/dlq/{id}/replay`).
- **Do not touch:** `adapters/postgres/tx.go`, `core/command/`, `migrations/0037..0039`.

### Session 8 — Lineage Waterfall, Recall Explainability & Scorecard (`s8-lineage-bench` + `s8-lineage-ui`)
- **Worktrees:**
  - `/Users/xraph/Work/TwinOS/fabriq/.worktrees/s8-lineage-bench` (`feat/s8-lineage-bench`)
  - `/Users/xraph/Work/TwinOS/fabriq-admin/.worktrees/s8-lineage-ui` (`feat/s8-lineage-ui`)
- **Scope (fabriq):**
  - EDIT `core/agent/recall.go` + NEW `core/agent/explain.go` + `explain_test.go` — opt-in `RecallRequest.Explain` populating `ContextPack.Explanation` and per-item RRF channel scores (`vector`, `search`, `graph` seed/hop provenance, Merkle digest pruning, token packing, per-channel latency).
  - NEW `forgeext/adminapi/lineage.go` + `lineage_test.go` & EDIT `forgeext/adminapi/recall.go` — `GET /admin/lineage/{entity}/{id}` cross-plane propagation status/lag endpoint + `explain` passthrough on `/admin/recall`.
  - NEW `benchmarks/scorecard_test.go` — zero-Docker reproducible fault-injection & throughput scorecard testing relay crash/redelivery idempotency, `LiveQuery` exact top-N convergence + shard failover under 1,000 random mutations, and p50/p95/p99 command-to-subscriber latency.
- **Scope (fabriq-admin):**
  - NEW `plugins/lineage/` (`@fabriq/plugin-lineage`: `LineagePage.tsx`, `RecallExplainPanel.tsx`, `index.tsx`, `lineage.test.tsx`) visualizing the cross-plane propagation waterfall and Recall RRF score breakdown.
- **Do not touch:** `core/command/`, `core/event/`, `adapters/`, `migrations/`, `packages/client/`, `packages/react/`.

---

## Shared Engineering & Verification Rules

1. **Strict TDD (`Red -> Green -> Refactor`):** Write failing tests first, run them to confirm the expected failure, implement minimal DRY production code, and re-run until green. Record Red and Green runs in `.task-<slug>-report.md`.
2. **Module isolation:** `core/` and `adapters/wardenauthz/` are independent Go modules. Always prefix commands with `GOWORK=off` and `cd` into the module directory to test it (`(cd core && GOWORK=off go test -race -count=1 ./...)`).
3. **No Docker integration tests:** Keep all verification fast, deterministic, and runnable in Standard Sandbox Mode (`BypassSandbox: false`).
4. **Lint & architecture gates:**
   - `depguard`: no raw drivers outside `adapters/`, `migrations/`, and `fabriqtest/`.
   - `core` purity: `TestCoreHasNoDriverDependencies` must pass.
   - `revive`: doc comments on all exported names.
   - `govet`: no `err` variable shadowing in non-test `.go` files.
   - `gofmt -l .` clean and `GOWORK=off go vet ./...` clean.
5. **Commit hygiene:** Conventional Commits (`feat(...): ...`) on your assigned `feat/<slug>` branch. Never modify files outside your assigned worktree(s). Never touch `main`.

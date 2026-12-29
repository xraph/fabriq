package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/fabriqtest"
)

const testTenant = "tenant-alpha"

type testNote struct {
	grove.BaseModel `grove:"table:notes" json:"-"`

	ID      string `grove:"id,pk" json:"id"`
	Tenant  string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version int64  `grove:"version,notnull" json:"version"`
	Title   string `grove:"title,notnull" json:"title"`
	Status  string `grove:"status" json:"status"`
}

func newTestWorld(t *testing.T) (*fabriqtest.World, query.Fabric) {
	t.Helper()
	reg := registry.New()
	if err := reg.Register(registry.EntitySpec{
		Name: "widget",
		Kind: registry.KindAggregate,
		Schema: &registry.DynamicSchema{
			Table: "ds_widgets",
			Columns: []registry.DynamicColumn{
				{Name: "name", Type: registry.ColText, NotNull: true},
				{Name: "colour", Type: registry.ColText},
			},
		},
	}); err != nil {
		t.Fatalf("register widget: %v", err)
	}
	if err := reg.Register(registry.EntitySpec{
		Name:  "note",
		Kind:  registry.KindAggregate,
		Model: testNote{},
	}); err != nil {
		t.Fatalf("register note: %v", err)
	}
	if err := reg.Validate(); err != nil {
		t.Fatalf("validate registry: %v", err)
	}
	world := fabriqtest.NewWorld(reg)
	return world, fabriqtest.NewFabric(world)
}

type stubRecaller struct {
	lastReq      agent.RecallRequest
	lastTenant   string
	lastBookmark string
	pack         agent.ContextPack
	err          error
}

func (s *stubRecaller) Recall(ctx context.Context, req agent.RecallRequest) (agent.ContextPack, error) {
	s.lastReq = req
	s.lastTenant, _ = tenant.FromContext(ctx)
	s.lastBookmark = BookmarkFromContext(ctx)
	if s.err != nil {
		return agent.ContextPack{}, s.err
	}
	return s.pack, nil
}

func headerAuth(r *http.Request) (context.Context, error) {
	tid := r.Header.Get("X-Tenant-ID")
	if tid == "" {
		return nil, tenant.ErrNoTenant
	}
	return tenant.WithTenant(r.Context(), tid)
}

func doJSONPost(t *testing.T, handler http.Handler, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	switch v := body.(type) {
	case string:
		reader = strings.NewReader(v)
	case nil:
		reader = bytes.NewReader(nil)
	default:
		buf, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		reader = bytes.NewReader(buf)
	}
	req := httptest.NewRequest(http.MethodPost, path, reader)
	req.Header.Set("Content-Type", "application/json")
	for k, val := range headers {
		req.Header.Set(k, val)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestBookmarkRoundTrip(t *testing.T) {
	in := Bookmark{AggID: "01JABC", Version: 4, EventID: "01JEVT"}
	tok, err := EncodeBookmark(in)
	if err != nil {
		t.Fatalf("EncodeBookmark: %v", err)
	}
	if tok == "" {
		t.Fatal("expected non-empty bookmark token")
	}
	got, err := DecodeBookmark(tok)
	if err != nil {
		t.Fatalf("DecodeBookmark: %v", err)
	}
	if got != in {
		t.Fatalf("got %+v, want %+v", got, in)
	}
	if _, err := DecodeBookmark("!!!not-valid!!!"); err == nil {
		t.Fatal("expected error decoding invalid bookmark")
	}
}

func TestNewHTTPHandler_RequiresFabric(t *testing.T) {
	if _, err := NewHTTPHandler(HTTPConfig{}); err == nil {
		t.Fatal("expected error when Fabric is nil")
	}
}

func TestHTTPAPI_ExecLifecycleAndBookmark(t *testing.T) {
	world, fab := newTestWorld(t)
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	hdrs := map[string]string{"X-Tenant-ID": testTenant}

	// Create dynamic entity.
	rec := doJSONPost(t, h, "/api/v1/exec", map[string]any{
		"entity":  "widget",
		"op":      "create",
		"payload": map[string]any{"name": "Sprocket", "colour": "blue"},
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("create status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	bmToken := rec.Header().Get(HeaderBookmark)
	if bmToken == "" {
		t.Fatalf("expected %s header on exec response", HeaderBookmark)
	}
	var created ExecResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create: %v", err)
	}
	if created.AggID == "" || created.Version != 1 || created.EventID == "" || created.Bookmark != bmToken {
		t.Fatalf("unexpected create response: %+v (header=%q)", created, bmToken)
	}
	bm, err := DecodeBookmark(bmToken)
	if err != nil {
		t.Fatalf("DecodeBookmark: %v", err)
	}
	if bm.AggID != created.AggID || bm.Version != 1 || bm.EventID != created.EventID {
		t.Fatalf("bookmark mismatch: %+v vs %+v", bm, created)
	}

	// Update with stale expected_version -> 409 version_conflict.
	stale := int64(99)
	rec = doJSONPost(t, h, "/api/v1/exec", map[string]any{
		"entity":           "widget",
		"op":               "update",
		"agg_id":           created.AggID,
		"expected_version": stale,
		"payload":          map[string]any{"name": "Sprocket v2", "colour": "green"},
	}, hdrs)
	if rec.Code != http.StatusConflict {
		t.Fatalf("stale update status = %d, want 409; body=%s", rec.Code, rec.Body.String())
	}

	// Update with matching expected_version -> 200, version 2.
	rec = doJSONPost(t, h, "/api/v1/exec", map[string]any{
		"entity":           "widget",
		"op":               "update",
		"agg_id":           created.AggID,
		"expected_version": 1,
		"payload":          map[string]any{"name": "Sprocket v2", "colour": "green"},
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("update status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var updated ExecResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &updated); err != nil {
		t.Fatalf("decode update: %v", err)
	}
	if updated.Version != 2 {
		t.Fatalf("updated version = %d, want 2", updated.Version)
	}

	// Delete.
	rec = doJSONPost(t, h, "/api/v1/exec", map[string]any{
		"entity": "widget",
		"op":     "delete",
		"agg_id": created.AggID,
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// Unknown op -> 400.
	rec = doJSONPost(t, h, "/api/v1/exec", map[string]any{
		"entity": "widget",
		"op":     "bogus",
	}, hdrs)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown op status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
}

func TestHTTPAPI_ExecBatchAndTypedQueries(t *testing.T) {
	world, fab := newTestWorld(t)
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	hdrs := map[string]string{"X-Tenant-ID": testTenant}

	// Batch create typed struct entities.
	rec := doJSONPost(t, h, "/api/v1/exec-batch", map[string]any{
		"commands": []map[string]any{
			{"entity": "note", "op": "create", "payload": map[string]any{"title": "Alpha", "status": "open"}},
			{"entity": "note", "op": "create", "payload": map[string]any{"title": "Beta", "status": "closed"}},
		},
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("exec-batch status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var batch ExecBatchResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &batch); err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	if len(batch.Results) != 2 {
		t.Fatalf("len(results) = %d, want 2", len(batch.Results))
	}
	wantBM := batch.Results[1].Bookmark
	if got := rec.Header().Get(HeaderBookmark); got != wantBM || got == "" {
		t.Fatalf("batch %s header = %q, want %q", HeaderBookmark, got, wantBM)
	}

	// Query get typed entity with incoming bookmark echoed.
	rec = doJSONPost(t, h, "/api/v1/query/get", map[string]any{
		"entity": "note",
		"id":     batch.Results[0].AggID,
	}, map[string]string{"X-Tenant-ID": testTenant, HeaderBookmark: wantBM})
	if rec.Code != http.StatusOK {
		t.Fatalf("query/get status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(HeaderBookmark); got != wantBM {
		t.Fatalf("query/get echoed bookmark = %q, want %q", got, wantBM)
	}
	var getResp struct {
		Entity string   `json:"entity"`
		ID     string   `json:"id"`
		Row    testNote `json:"row"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &getResp); err != nil {
		t.Fatalf("decode get: %v", err)
	}
	if getResp.Row.Title != "Alpha" || getResp.Row.Status != "open" {
		t.Fatalf("unexpected row: %+v", getResp.Row)
	}

	// Query get missing -> 404.
	rec = doJSONPost(t, h, "/api/v1/query/get", map[string]any{
		"entity": "note",
		"id":     "does-not-exist",
	}, hdrs)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing get status = %d, want 404; body=%s", rec.Code, rec.Body.String())
	}

	// Query list with structured filter and order.
	rec = doJSONPost(t, h, "/api/v1/query/list", map[string]any{
		"entity":   "note",
		"where":    []map[string]any{{"column": "status", "op": "eq", "value": "open"}},
		"order_by": "title ASC",
		"limit":    10,
	}, map[string]string{"X-Tenant-ID": testTenant, HeaderBookmark: wantBM})
	if rec.Code != http.StatusOK {
		t.Fatalf("query/list status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(HeaderBookmark); got != wantBM {
		t.Fatalf("query/list echoed bookmark = %q, want %q", got, wantBM)
	}
	var listResp struct {
		Entity string     `json:"entity"`
		Rows   []testNote `json:"rows"`
		Count  int        `json:"count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if listResp.Count != 1 || len(listResp.Rows) != 1 || listResp.Rows[0].Title != "Alpha" {
		t.Fatalf("unexpected list response: %+v", listResp)
	}
}

func TestHTTPAPI_DynamicQueryGetAndEmptyList(t *testing.T) {
	world, fab := newTestWorld(t)
	ctx := tenant.MustWithTenant(t.Context(), testTenant)
	res, err := fab.Exec(ctx, command.Command{
		Entity:  "widget",
		Op:      command.OpCreate,
		Payload: map[string]any{"name": "Cog", "colour": "red"},
	})
	if err != nil {
		t.Fatalf("seed widget: %v", err)
	}
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	hdrs := map[string]string{"X-Tenant-ID": testTenant}

	// Dynamic get works through GetMany (Binding.Populate rejects dynamic entities).
	rec := doJSONPost(t, h, "/api/v1/query/get", map[string]any{
		"entity": "widget",
		"id":     res.AggID,
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("dynamic get status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var got struct {
		Row map[string]any `json:"row"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode dynamic get: %v", err)
	}
	if got.Row["name"] != "Cog" {
		t.Fatalf("got row %+v, want name=Cog", got.Row)
	}

	// Dynamic list with zero matches serializes rows as [] rather than null.
	rec = doJSONPost(t, h, "/api/v1/query/list", map[string]any{
		"entity": "widget",
		"where":  []map[string]any{{"column": "colour", "op": "eq", "value": "ultraviolet"}},
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("dynamic list status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), `"rows":null`) {
		t.Fatalf("expected empty JSON array for rows, got %s", rec.Body.String())
	}
}

func TestHTTPAPI_Recall(t *testing.T) {
	world, fab := newTestWorld(t)

	// Not configured when Recaller is nil -> 501.
	hNoRecall, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	rec := doJSONPost(t, hNoRecall, "/api/v1/recall", map[string]any{"query": "cog"}, map[string]string{"X-Tenant-ID": testTenant})
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("unconfigured recall status = %d, want 501; body=%s", rec.Code, rec.Body.String())
	}

	// Configured recaller receives tenant, bookmark, and filters.
	stub := &stubRecaller{
		pack: agent.ContextPack{
			Items: []agent.ContextItem{
				{Entity: "widget", ID: "w1", Row: json.RawMessage(`{"name":"Cog"}`), Score: 0.9, Source: []string{"search"}, Tokens: 12},
			},
			Tokens: 12,
		},
	}
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		Recaller: stub,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	rec = doJSONPost(t, h, "/api/v1/recall", map[string]any{
		"query":    "cog",
		"entities": []string{"widget"},
		"k":        5,
		"filters":  []map[string]any{{"column": "colour", "op": "eq", "value": "red"}},
	}, map[string]string{"X-Tenant-ID": testTenant, HeaderBookmark: "bm-123"})
	if rec.Code != http.StatusOK {
		t.Fatalf("recall status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(HeaderBookmark) != "bm-123" {
		t.Fatalf("expected echoed bookmark bm-123, got %q", rec.Header().Get(HeaderBookmark))
	}
	if stub.lastTenant != testTenant || stub.lastBookmark != "bm-123" {
		t.Fatalf("context mismatch: tenant=%q bookmark=%q", stub.lastTenant, stub.lastBookmark)
	}
	if len(stub.lastReq.Filters) != 1 || stub.lastReq.Filters[0].Op != query.OpEq || stub.lastReq.Filters[0].Column != "colour" {
		t.Fatalf("unexpected recall filters: %+v", stub.lastReq.Filters)
	}
	if stub.lastReq.Budget != defaultHTTPBudget {
		t.Fatalf("budget = %d, want %d", stub.lastReq.Budget, defaultHTTPBudget)
	}
	if strings.Contains(rec.Body.String(), `"warnings":null`) {
		t.Fatalf("expected empty JSON array for warnings, got %s", rec.Body.String())
	}
}

func TestHTTPAPI_AuthMethodAndErrorSanitization(t *testing.T) {
	world, fab := newTestWorld(t)
	stub := &stubRecaller{err: errors.New("secret postgres password leak")}
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		Recaller: stub,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}

	// Missing tenant -> 401.
	rec := doJSONPost(t, h, "/api/v1/query/get", map[string]any{"entity": "widget", "id": "1"}, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing tenant status = %d, want 401; body=%s", rec.Code, rec.Body.String())
	}

	// Wrong HTTP method -> 405.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/exec", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d, want 405", rec.Code)
	}

	// Raw unstructured error -> generic 500 without leaking raw message.
	rec = doJSONPost(t, h, "/api/v1/recall", map[string]any{"query": "boom", "entities": []string{"widget"}}, map[string]string{"X-Tenant-ID": testTenant})
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("internal err status = %d, want 500; body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "secret postgres password") {
		t.Fatalf("error response leaked internal detail: %s", rec.Body.String())
	}

	// Structured fabriqerr preserved.
	stub.err = fabriqerr.New(fabriqerr.CodeTimeout, "timed out")
	rec = doJSONPost(t, h, "/api/v1/recall", map[string]any{"query": "slow", "entities": []string{"widget"}}, map[string]string{"X-Tenant-ID": testTenant})
	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("timeout err status = %d, want 504; body=%s", rec.Code, rec.Body.String())
	}
}

func TestHTTPGateway_PatchIdempotencyAndNativeBookmark(t *testing.T) {
	world, fab := newTestWorld(t)
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	hdrs := map[string]string{"X-Tenant-ID": testTenant}

	// Create with idempotency key and causation metadata.
	createBody := map[string]any{
		"entity":          "widget",
		"op":              "create",
		"agg_id":          "w-patch-1",
		"payload":         map[string]any{"name": "Alpha", "colour": "blue"},
		"idempotency_key": "idem-create-1",
		"actor_id":        "user-1",
		"causation_id":    "cause-1",
		"correlation_id":  "corr-1",
	}
	rec1 := doJSONPost(t, h, "/api/v1/exec", createBody, hdrs)
	if rec1.Code != http.StatusOK {
		t.Fatalf("create status = %d, body = %s", rec1.Code, rec1.Body.String())
	}
	var res1 ExecResponse
	if err := json.Unmarshal(rec1.Body.Bytes(), &res1); err != nil {
		t.Fatal(err)
	}
	if res1.Bookmark == "" || rec1.Header().Get(HeaderBookmark) != res1.Bookmark {
		t.Fatalf("expected bookmark header to match body: hdr=%q body=%q", rec1.Header().Get(HeaderBookmark), res1.Bookmark)
	}

	// Idempotent replay returns identical result without advancing version.
	recReplay := doJSONPost(t, h, "/api/v1/exec", createBody, hdrs)
	if recReplay.Code != http.StatusOK {
		t.Fatalf("replay status = %d, body = %s", recReplay.Code, recReplay.Body.String())
	}
	var resReplay ExecResponse
	if err := json.Unmarshal(recReplay.Body.Bytes(), &resReplay); err != nil {
		t.Fatal(err)
	}
	if resReplay.EventID != res1.EventID || resReplay.Version != res1.Version {
		t.Fatalf("replay mismatch: got=%+v want=%+v", resReplay, res1)
	}

	// Conflicting payload under same idempotency key -> 409 Conflict.
	conflictBody := map[string]any{
		"entity":          "widget",
		"op":              "create",
		"agg_id":          "w-patch-1",
		"payload":         map[string]any{"name": "Different", "colour": "red"},
		"idempotency_key": "idem-create-1",
	}
	recConflict := doJSONPost(t, h, "/api/v1/exec", conflictBody, hdrs)
	if recConflict.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, want 409; body=%s", recConflict.Code, recConflict.Body.String())
	}

	// OpPatch updates only the specified field.
	recPatch := doJSONPost(t, h, "/api/v1/exec", map[string]any{
		"entity":         "widget",
		"op":             "patch",
		"agg_id":         "w-patch-1",
		"patch":          map[string]any{"name": "Beta"},
		"actor_id":       "user-2",
		"causation_id":   res1.EventID,
		"correlation_id": "corr-1",
	}, map[string]string{"X-Tenant-ID": testTenant, HeaderBookmark: res1.Bookmark})
	if recPatch.Code != http.StatusOK {
		t.Fatalf("patch status = %d, want 200; body=%s", recPatch.Code, recPatch.Body.String())
	}
	var resPatch ExecResponse
	if err := json.Unmarshal(recPatch.Body.Bytes(), &resPatch); err != nil {
		t.Fatal(err)
	}
	if resPatch.Version != 2 {
		t.Fatalf("patch version = %d, want 2", resPatch.Version)
	}

	// Verify row merged properly (colour preserved).
	recGet := doJSONPost(t, h, "/api/v1/query/get", map[string]any{
		"entity": "widget",
		"id":     "w-patch-1",
	}, hdrs)
	if recGet.Code != http.StatusOK {
		t.Fatalf("get status = %d, body = %s", recGet.Code, recGet.Body.String())
	}
	var gotResp struct {
		Row map[string]any `json:"row"`
	}
	if err := json.Unmarshal(recGet.Body.Bytes(), &gotResp); err != nil {
		t.Fatal(err)
	}
	if gotResp.Row["name"] != "Beta" || gotResp.Row["colour"] != "blue" {
		t.Fatalf("patched row = %+v, want name=Beta colour=blue", gotResp.Row)
	}
}

func TestHTTPAPI_RecallExplainForwarded(t *testing.T) {
	world, fab := newTestWorld(t)
	stub := &stubRecaller{
		pack: agent.ContextPack{
			Items: []agent.ContextItem{
				{
					Entity: "widget",
					ID:     "w1",
					Row:    json.RawMessage(`{"name":"Pump"}`),
					Score:  0.032,
					Source: []string{"search"},
					Tokens: 10,
					Explain: &agent.ItemExplanation{
						TotalScore: 0.032,
						Channels:   []agent.ChannelScore{{Channel: "search", Rank: 1, Weight: 1, Contribution: 0.032}},
					},
				},
			},
			Tokens: 10,
			Explanation: &agent.RecallExplanation{
				RRFK: 60,
				Channels: []agent.ChannelLatency{
					{Channel: "search", DurationMS: 2, DurationNS: 2_000_000, Candidates: 1},
				},
				Altitude: agent.AltitudeDecision{Requested: "auto", Resolved: "entity", Budget: 500},
				Budget:   agent.BudgetSummary{Budget: 500, UsedTokens: 10, KeptItems: 1},
			},
		},
	}
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		Recaller: stub,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	rec := doJSONPost(t, h, "/api/v1/recall", map[string]any{
		"query":    "pump",
		"entities": []string{"widget"},
		"explain":  true,
	}, map[string]string{"X-Tenant-ID": testTenant})
	if rec.Code != http.StatusOK {
		t.Fatalf("recall explain status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if !stub.lastReq.Explain {
		t.Fatalf("Recaller did not receive Explain=true: %+v", stub.lastReq)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body["explanation"] == nil {
		t.Fatalf("missing explanation in response body: %s", rec.Body.String())
	}
	items, _ := body["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["explain"] == nil {
		t.Fatalf("missing item explain in response body: %s", rec.Body.String())
	}
}

type stubResumer struct {
	delta agent.RegroundDelta
	err   error
	got   RegroundHTTPRequest
}

func (s *stubResumer) Reground(_ context.Context, req RegroundHTTPRequest) (agent.RegroundDelta, error) {
	s.got = req
	if s.err != nil {
		return agent.RegroundDelta{}, s.err
	}
	return s.delta, nil
}

func TestHTTPAPI_RecallFormatAndReground(t *testing.T) {
	world, fab := newTestWorld(t)
	stub := &stubRecaller{
		pack: agent.ContextPack{
			Items: []agent.ContextItem{
				{Entity: "widget", ID: "w1", Row: json.RawMessage(`{"name":"Pump"}`), Score: 0.5, Source: []string{"search"}, Tokens: 8},
			},
			Tokens: 8,
		},
	}

	// Without Resumer, POST /api/v1/reground returns 501.
	hNoResumer, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		Recaller: stub,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	rec501 := doJSONPost(t, hNoResumer, "/api/v1/reground", map[string]any{}, map[string]string{"X-Tenant-ID": testTenant})
	if rec501.Code != http.StatusNotImplemented {
		t.Fatalf("unconfigured reground status = %d, want 501; body=%s", rec501.Code, rec501.Body.String())
	}

	// Recall with format="markdown" and format="xml" populates formatted.
	for _, tc := range []struct {
		format string
		want   string
	}{
		{"markdown", "## Authoritative Records"},
		{"xml", "<context "},
	} {
		rec := doJSONPost(t, hNoResumer, "/api/v1/recall", map[string]any{
			"query":    "pump",
			"entities": []string{"widget"},
			"format":   tc.format,
		}, map[string]string{"X-Tenant-ID": testTenant})
		if rec.Code != http.StatusOK {
			t.Fatalf("format=%s status=%d body=%s", tc.format, rec.Code, rec.Body.String())
		}
		var got agent.ContextPack
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if !strings.Contains(got.Formatted, tc.want) {
			t.Fatalf("format=%s formatted=%q missing %q", tc.format, got.Formatted, tc.want)
		}
	}

	// With Resumer: valid request returns 200 RegroundDelta; bad cursor returns 400.
	resumer := &stubResumer{
		delta: agent.RegroundDelta{
			Changed:    []agent.DigestDelta{},
			Deleted:    []string{},
			Unchanged:  3,
			NextCursor: "cur-2",
			Markdown:   "## Context Delta (0 Changed, 0 Deleted, 3 Unchanged)",
		},
	}
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		Recaller: stub,
		Resumer:  resumer,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	rec := doJSONPost(t, h, "/api/v1/reground", map[string]any{
		"cursor": "cur-1",
		"scope":  "site-1",
		"budget": 500,
	}, map[string]string{"X-Tenant-ID": testTenant})
	if rec.Code != http.StatusOK {
		t.Fatalf("reground status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if resumer.got.Cursor != "cur-1" || resumer.got.Scope != "site-1" || resumer.got.Budget != 500 {
		t.Fatalf("unexpected reground req: %+v", resumer.got)
	}
	var delta agent.RegroundDelta
	if err := json.Unmarshal(rec.Body.Bytes(), &delta); err != nil {
		t.Fatalf("decode delta: %v", err)
	}
	if delta.NextCursor != "cur-2" || delta.Unchanged != 3 {
		t.Fatalf("unexpected delta: %+v", delta)
	}

	resumer.err = fabriqerr.New(fabriqerr.CodeInvalidInput, "invalid session cursor")
	rec400 := doJSONPost(t, h, "/api/v1/reground", map[string]any{"cursor": "bad!"}, map[string]string{"X-Tenant-ID": testTenant})
	if rec400.Code != http.StatusBadRequest {
		t.Fatalf("bad cursor status = %d, want 400; body=%s", rec400.Code, rec400.Body.String())
	}
}

func TestHTTPAPI_UpsertAndInOrFilters(t *testing.T) {
	world, fab := newTestWorld(t)
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:   fab,
		Registry: world.Registry,
		AuthFunc: headerAuth,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	hdrs := map[string]string{"X-Tenant-ID": testTenant}

	// Upsert creates version 1 when absent.
	rec := doJSONPost(t, h, "/api/v1/exec", map[string]any{
		"entity":  "widget",
		"op":      "upsert",
		"agg_id":  "w-upsert-1",
		"payload": map[string]any{"name": "Valve", "colour": "silver"},
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("upsert create status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var res1 ExecResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &res1); err != nil {
		t.Fatalf("decode upsert create: %v", err)
	}
	if res1.AggID != "w-upsert-1" || res1.Version != 1 {
		t.Fatalf("unexpected upsert create response: %+v", res1)
	}

	// Upsert updates to version 2 when present.
	rec = doJSONPost(t, h, "/api/v1/exec", map[string]any{
		"entity":  "widget",
		"op":      "upsert",
		"agg_id":  "w-upsert-1",
		"payload": map[string]any{"name": "Valve Pro", "colour": "gold"},
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("upsert update status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var res2 ExecResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &res2); err != nil {
		t.Fatalf("decode upsert update: %v", err)
	}
	if res2.Version != 2 {
		t.Fatalf("upsert update version = %d, want 2", res2.Version)
	}

	// Seed two additional widgets for IN and OR query tests.
	for _, p := range []map[string]any{
		{"name": "Gear", "colour": "blue"},
		{"name": "Spring", "colour": "red"},
	} {
		r := doJSONPost(t, h, "/api/v1/exec", map[string]any{
			"entity":  "widget",
			"op":      "create",
			"payload": p,
		}, hdrs)
		if r.Code != http.StatusOK {
			t.Fatalf("seed widget status = %d; body=%s", r.Code, r.Body.String())
		}
	}

	// List with recursive OR group containing an IN predicate.
	rec = doJSONPost(t, h, "/api/v1/query/list", map[string]any{
		"entity": "widget",
		"where": []map[string]any{
			{
				"or": []map[string]any{
					{"column": "colour", "op": "in", "value": []string{"gold", "blue"}},
					{"column": "name", "op": "eq", "value": "Spring"},
				},
			},
		},
	}, hdrs)
	if rec.Code != http.StatusOK {
		t.Fatalf("in/or list status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		Rows  []map[string]any `json:"rows"`
		Count int              `json:"count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode in/or list: %v", err)
	}
	if listResp.Count != 3 || len(listResp.Rows) != 3 {
		t.Fatalf("in/or count = %d (rows=%d), want 3; body=%s", listResp.Count, len(listResp.Rows), rec.Body.String())
	}
}

func TestHTTPAPI_ContextTenantWithoutAuthFuncAndMaxBodyBytes(t *testing.T) {
	world, fab := newTestWorld(t)
	h, err := NewHTTPHandler(HTTPConfig{
		Fabric:       fab,
		Registry:     world.Registry,
		MaxBodyBytes: 64,
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}

	// Middleware-stamped tenant context propagates when AuthFunc is nil.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/query/list", strings.NewReader(`{"entity":"widget"}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(tenant.MustWithTenant(req.Context(), testTenant))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("context tenant status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// Unstamped context without AuthFunc still fails with 401.
	reqNoTenant := httptest.NewRequest(http.MethodPost, "/api/v1/query/list", strings.NewReader(`{"entity":"widget"}`))
	reqNoTenant.Header.Set("Content-Type", "application/json")
	recNoTenant := httptest.NewRecorder()
	h.ServeHTTP(recNoTenant, reqNoTenant)
	if recNoTenant.Code != http.StatusUnauthorized {
		t.Fatalf("missing context tenant status = %d, want 401; body=%s", recNoTenant.Code, recNoTenant.Body.String())
	}

	// Oversized request body returns 413 with structured JSON error.
	oversized := `{"entity":"widget","op":"create","payload":{"name":"` + strings.Repeat("x", 128) + `"}}`
	reqBig := httptest.NewRequest(http.MethodPost, "/api/v1/exec", strings.NewReader(oversized))
	reqBig.Header.Set("Content-Type", "application/json")
	reqBig = reqBig.WithContext(tenant.MustWithTenant(reqBig.Context(), testTenant))
	recBig := httptest.NewRecorder()
	h.ServeHTTP(recBig, reqBig)
	if recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status = %d, want 413; body=%s", recBig.Code, recBig.Body.String())
	}
	var errBody struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recBig.Body.Bytes(), &errBody); err != nil {
		t.Fatalf("decode 413 body: %v", err)
	}
	if errBody.Error.Code != string(fabriqerr.CodeInvalidInput) || errBody.Error.Message == "" {
		t.Fatalf("unexpected 413 error payload: %+v", errBody)
	}
}

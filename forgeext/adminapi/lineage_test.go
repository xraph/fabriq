package adminapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xraph/forge"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/domain"
	"github.com/xraph/fabriq/fabriqtest"
)

func buildHandler(t *testing.T, e *Extension) http.Handler {
	t.Helper()
	app := forge.NewApp(forge.AppConfig{Name: "admin-api-test", HTTPAddress: ":0"})
	if err := app.RegisterController(newAdminController(e)); err != nil {
		t.Fatalf("register controller: %v", err)
	}
	return app.Router().Handler()
}

func doInProcess(t *testing.T, h http.Handler, method, target string, body io.Reader) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, body)
	req.Header.Set(testTenantHeader, testTenantID)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

type memStateRepo struct {
	applied map[string]int64
	states  map[string]projection.State
	err     error
}

func newMemStateRepo() *memStateRepo {
	return &memStateRepo{
		applied: map[string]int64{},
		states:  map[string]projection.State{},
	}
}

func (m *memStateRepo) AppliedVersion(_ context.Context, tenantID, proj, aggregate, aggID string) (int64, error) {
	if m.err != nil {
		return 0, m.err
	}
	return m.applied[tenantID+"|"+proj+"|"+aggregate+"|"+aggID], nil
}

func (m *memStateRepo) Get(_ context.Context, tenantID, proj string) (projection.State, error) {
	if m.err != nil {
		return projection.State{}, m.err
	}
	if st, ok := m.states[tenantID+"|"+proj]; ok {
		return st, nil
	}
	return projection.State{TenantID: tenantID, Projection: proj, ModelVersion: 1, Status: "live"}, nil
}

func (m *memStateRepo) Upsert(_ context.Context, s projection.State) error {
	if m.err != nil {
		return m.err
	}
	m.states[s.TenantID+"|"+s.Projection] = s
	return nil
}

func buildLineageWorld(t *testing.T) (*fabriqtest.World, string) {
	t.Helper()
	spec := searchableWidgetSpec()
	spec.GraphNode = "Widget"

	reg := registry.New()
	if err := reg.Register(spec); err != nil {
		t.Fatalf("register widget: %v", err)
	}
	if err := reg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	world := fabriqtest.NewWorld(reg)
	exec, err := command.NewExecutor(reg, world.Store)
	if err != nil {
		t.Fatalf("executor: %v", err)
	}
	ctx, err := tenant.WithTenant(t.Context(), testTenantID)
	if err != nil {
		t.Fatalf("tenant: %v", err)
	}
	// Create (v1), update (v2), update (v3).
	res, err := exec.Exec(ctx, command.Command{Entity: "widget", Op: command.OpCreate, Payload: map[string]any{"name": "Sprocket", "colour": "blue"}})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	id := res.AggID
	for _, col := range []string{"green", "red"} {
		if _, err = exec.Exec(ctx, command.Command{Entity: "widget", Op: command.OpUpdate, AggID: id, Payload: map[string]any{"name": "Sprocket", "colour": col}}); err != nil {
			t.Fatalf("update: %v", err)
		}
	}
	if err = world.Vector.Upsert(ctx, "widget", id, []float32{1, 0, 0}, nil); err != nil {
		t.Fatalf("upsert vector: %v", err)
	}
	return world, id
}

func TestLineage_NotFound(t *testing.T) {
	world, _ := buildLineageWorld(t)
	e := fakeBackedAdminExt(t, world)
	h := buildHandler(t, e)

	rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/widget/missing-id", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404, body = %s", rec.Code, rec.Body.String())
	}
}

func TestLineage_UnknownEntity(t *testing.T) {
	world, _ := buildLineageWorld(t)
	e := fakeBackedAdminExt(t, world)
	h := buildHandler(t, e)

	rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/nope/123", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400, body = %s", rec.Code, rec.Body.String())
	}
}

func TestLineage_CrossPlaneStatus(t *testing.T) {
	world, id := buildLineageWorld(t)
	e := fakeBackedAdminExt(t, world)
	sr := newMemStateRepo()
	sr.applied[testTenantID+"|graph|widget|"+id] = 3
	sr.applied[testTenantID+"|search|widget|"+id] = 1
	sr.states[testTenantID+"|graph"] = projection.State{TenantID: testTenantID, Projection: "graph", ModelVersion: 2, Status: "live", TargetName: "t_v2", EventVersion: "01EV3"}
	sr.states[testTenantID+"|search"] = projection.State{TenantID: testTenantID, Projection: "search", ModelVersion: 1, Status: "live", TargetName: "idx_v1", EventVersion: "01EV1"}
	e.stateRepo = sr

	h := buildHandler(t, e)

	rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/widget/"+id, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
	}

	var got lineageResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Entity != "widget" || got.ID != id {
		t.Fatalf("entity/id = %s/%s, want widget/%s", got.Entity, got.ID, id)
	}
	if got.TruthVersion != 3 {
		t.Fatalf("truthVersion = %d, want 3", got.TruthVersion)
	}
	if got.OverallStatus != "lagging" {
		t.Fatalf("overallStatus = %q, want lagging", got.OverallStatus)
	}
	if got.MaxVersionLag != 2 {
		t.Fatalf("maxVersionLag = %d, want 2", got.MaxVersionLag)
	}

	byPlane := map[string]lineageStage{}
	wantOrder := []string{"relational", "outbox", "graph", "search", "vector", "distill"}
	if len(got.Stages) != len(wantOrder) {
		t.Fatalf("stages len = %d, want %d (%+v)", len(got.Stages), len(wantOrder), got.Stages)
	}
	for i, s := range got.Stages {
		if s.Plane != wantOrder[i] {
			t.Fatalf("stage[%d] = %q, want %q", i, s.Plane, wantOrder[i])
		}
		byPlane[s.Plane] = s
	}
	if byPlane["relational"].Status != "synced" || byPlane["relational"].Version != 3 {
		t.Fatalf("unexpected relational stage: %+v", byPlane["relational"])
	}
	if byPlane["outbox"].Status != "unavailable" {
		t.Fatalf("expected outbox unavailable on fake SQL, got %+v", byPlane["outbox"])
	}
	if byPlane["graph"].Status != "synced" || byPlane["graph"].Version != 3 || byPlane["graph"].VersionLag != 0 {
		t.Fatalf("unexpected graph stage: %+v", byPlane["graph"])
	}
	if byPlane["search"].Status != "lagging" || byPlane["search"].Version != 1 || byPlane["search"].VersionLag != 2 {
		t.Fatalf("unexpected search stage: %+v", byPlane["search"])
	}
	if byPlane["vector"].Status != "synced" {
		t.Fatalf("unexpected vector stage: %+v", byPlane["vector"])
	}
	if byPlane["distill"].Status != "not_applicable" {
		t.Fatalf("unexpected distill stage: %+v", byPlane["distill"])
	}
	if got.Events == nil {
		t.Fatal("events must be non-nil slice")
	}
}

func TestLineage_NotApplicablePlanes(t *testing.T) {
	world := buildTestWorld(t) // widget has no search, graph, embed, or digest_node
	ctx, err := tenant.WithTenant(t.Context(), testTenantID)
	if err != nil {
		t.Fatal(err)
	}
	var rows []map[string]any
	if err = world.Rel.List(ctx, "widget", query.ListQuery{Limit: 10}, &rows); err != nil || len(rows) == 0 {
		t.Fatalf("list widgets: %v (len=%d)", err, len(rows))
	}
	id := rows[0]["id"].(string)

	e := fakeBackedAdminExt(t, world)
	h := buildHandler(t, e)

	rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/widget/"+id, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
	}
	var got lineageResponse
	if err = json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	for _, s := range got.Stages {
		switch s.Plane {
		case "graph", "search", "vector", "distill":
			if s.Status != "not_applicable" {
				t.Errorf("plane %s = %q, want not_applicable", s.Plane, s.Status)
			}
		}
	}
	if got.OverallStatus != "partial" {
		t.Errorf("overallStatus = %q, want partial (outbox unavailable on fake)", got.OverallStatus)
	}
}

func TestLineage_StateRepoFailureNoLeak(t *testing.T) {
	world, id := buildLineageWorld(t)
	e := fakeBackedAdminExt(t, world)
	e.stateRepo = &memStateRepo{err: errors.New("pgdriver: SQLSTATE 08006 secret host db.internal")}
	h := buildHandler(t, e)

	rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/widget/"+id, nil)
	body := rec.Body.Bytes()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (degraded stage error), body = %s", rec.Code, body)
	}
	if strings.Contains(string(body), "pgdriver") || strings.Contains(string(body), "SQLSTATE") || strings.Contains(string(body), "db.internal") {
		t.Fatalf("response leaked raw driver error: %s", body)
	}
	var got lineageResponse
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.OverallStatus != "error" {
		t.Fatalf("overallStatus = %q, want error", got.OverallStatus)
	}
}

func TestMeta_LineageCapability(t *testing.T) {
	world, _ := buildLineageWorld(t)
	e := fakeBackedAdminExt(t, world)
	h := buildHandler(t, e)

	rec := doInProcess(t, h, http.MethodGet, "/admin/meta", nil)
	var got metaResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !contains(got.Capabilities, "lineage.read") {
		t.Errorf("lineage.read capability not advertised: %v", got.Capabilities)
	}
}

func TestLineage_AuthorizerEnforced(t *testing.T) {
	world, id := buildLineageWorld(t)

	deny := AuthorizerFunc(func(_ context.Context, capName string) (bool, error) {
		return capName != "lineage.read", nil
	})
	hDeny := buildHandler(t, fakeBackedAdminExt(t, world, WithAuthorizer(deny)))
	if rec := doInProcess(t, hDeny, http.MethodGet, "/admin/lineage/widget/"+id, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("lineage denied status = %d, want 403", rec.Code)
	}

	errAuth := AuthorizerFunc(func(_ context.Context, _ string) (bool, error) {
		return false, errors.New("authz unavailable")
	})
	hErr := buildHandler(t, fakeBackedAdminExt(t, world, WithAuthorizer(errAuth)))
	if rec := doInProcess(t, hErr, http.MethodGet, "/admin/lineage/widget/"+id, nil); rec.Code != http.StatusInternalServerError {
		t.Fatalf("lineage authz err status = %d, want 500", rec.Code)
	}
}

type stubOutboxRel struct {
	query.RelationalQuerier
	rows []lineageOutboxRow
	err  error
}

func (s *stubOutboxRel) Query(_ context.Context, into any, _ string, _ ...any) error {
	if s.err != nil {
		return s.err
	}
	dest, ok := into.(*[]lineageOutboxRow)
	if !ok {
		return errors.New("unexpected Query target in stubOutboxRel")
	}
	*dest = append(*dest, s.rows...)
	return nil
}

type unconfiguredVector struct{}

func (unconfiguredVector) Upsert(context.Context, string, string, []float32, map[string]any) error {
	return fabriqerr.ErrStoreNotConfigured
}
func (unconfiguredVector) Similar(context.Context, query.VectorQuery, any) error {
	return fabriqerr.ErrStoreNotConfigured
}
func (unconfiguredVector) Delete(context.Context, string, string) error {
	return fabriqerr.ErrStoreNotConfigured
}
func (unconfiguredVector) Get(context.Context, string, string) ([]float32, error) {
	return nil, fabriqerr.ErrStoreNotConfigured
}
func (unconfiguredVector) DeleteByMeta(context.Context, string, map[string]string) error {
	return fabriqerr.ErrStoreNotConfigured
}

type lineageFabricOverride struct {
	query.Fabric
	rel query.RelationalQuerier
	vec query.VectorQuerier
}

func (f lineageFabricOverride) Relational() query.RelationalQuerier {
	if f.rel != nil {
		return f.rel
	}
	return f.Fabric.Relational()
}

func (f lineageFabricOverride) Vector() query.VectorQuerier {
	if f.vec != nil {
		return f.vec
	}
	return f.Fabric.Vector()
}

func stagesByPlane(t *testing.T, stages []lineageStage) map[string]lineageStage {
	t.Helper()
	out := make(map[string]lineageStage, len(stages))
	for _, s := range stages {
		out[s.Plane] = s
	}
	return out
}

func TestLineage_OutboxSQLSyncedAndLagging(t *testing.T) {
	world, id := buildLineageWorld(t)
	sr := newMemStateRepo()
	sr.applied[testTenantID+"|graph|widget|"+id] = 3
	sr.applied[testTenantID+"|search|widget|"+id] = 3

	t.Run("all planes synced", func(t *testing.T) {
		e := fakeBackedAdminExt(t, world)
		e.stateRepo = sr
		e.fabric = lineageFabricOverride{
			Fabric: e.fabric,
			rel: &stubOutboxRel{
				RelationalQuerier: world.Rel,
				rows: []lineageOutboxRow{
					{
						ID:          "01EV3",
						Version:     3,
						Type:        "widget.updated",
						At:          "2026-12-29T19:00:00.000Z",
						Published:   true,
						PublishedAt: "2026-12-29T19:00:00.015Z",
						StreamID:    "1700000000-0",
					},
				},
			},
		}
		h := buildHandler(t, e)
		rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/widget/"+id, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		var got lineageResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.OverallStatus != "synced" || got.MaxVersionLag != 0 {
			t.Fatalf("got status=%q maxLag=%d, want synced/0", got.OverallStatus, got.MaxVersionLag)
		}
		byPlane := stagesByPlane(t, got.Stages)
		ob := byPlane["outbox"]
		if ob.Status != "synced" || ob.LagMS == nil || *ob.LagMS != 15 {
			t.Fatalf("unexpected outbox stage: %+v", ob)
		}
		if len(got.Events) != 1 || got.Events[0].RelayLagMS == nil || *got.Events[0].RelayLagMS != 15 {
			t.Fatalf("unexpected outbox events: %+v", got.Events)
		}
	})

	t.Run("unpublished latest event lags", func(t *testing.T) {
		e := fakeBackedAdminExt(t, world)
		e.stateRepo = sr
		e.fabric = lineageFabricOverride{
			Fabric: e.fabric,
			rel: &stubOutboxRel{
				RelationalQuerier: world.Rel,
				rows: []lineageOutboxRow{
					{ID: "01EV3", Version: 3, Type: "widget.updated", At: "2026-12-29T19:00:02.000Z", Published: false},
					{ID: "01EV2", Version: 2, Type: "widget.updated", At: "2026-12-29T19:00:01.000Z", Published: true, PublishedAt: "2026-12-29T19:00:01.010Z"},
				},
			},
		}
		h := buildHandler(t, e)
		rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/widget/"+id, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		var got lineageResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		ob := stagesByPlane(t, got.Stages)["outbox"]
		if ob.Status != "lagging" || ob.Version != 2 || ob.VersionLag != 1 {
			t.Fatalf("unexpected outbox stage: %+v", ob)
		}
		if got.OverallStatus != "lagging" {
			t.Fatalf("overallStatus = %q, want lagging", got.OverallStatus)
		}
	})

	t.Run("outbox query error does not leak driver text", func(t *testing.T) {
		e := fakeBackedAdminExt(t, world)
		e.stateRepo = sr
		e.fabric = lineageFabricOverride{
			Fabric: e.fabric,
			rel: &stubOutboxRel{
				RelationalQuerier: world.Rel,
				err:               errors.New("pgdriver: SQLSTATE 42P01 relation secret_outbox missing"),
			},
		}
		h := buildHandler(t, e)
		rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/widget/"+id, nil)
		body := rec.Body.String()
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, body)
		}
		if strings.Contains(body, "pgdriver") || strings.Contains(body, "SQLSTATE") || strings.Contains(body, "secret_outbox") {
			t.Fatalf("response leaked raw driver text: %s", body)
		}
		var got lineageResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if stagesByPlane(t, got.Stages)["outbox"].Status != "error" {
			t.Fatalf("expected outbox status=error, got %+v", got.Stages)
		}
	})
}

type staticLineageItem struct {
	grove.BaseModel `grove:"table:static_lineage_items"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	Name            string `grove:"name,notnull"`
}

func TestLineage_StaticEntityAndDistillPlane(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:  "staticitem",
		Kind:  registry.KindAggregate,
		Model: (*staticLineageItem)(nil),
	})
	if err := reg.Register(digestNodeSpec()); err != nil {
		t.Fatal(err)
	}
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	world := fabriqtest.NewWorld(reg)
	exec, err := command.NewExecutor(reg, world.Store)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := tenant.WithTenant(t.Context(), testTenantID)
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Exec(ctx, command.Command{
		Entity:  "staticitem",
		Op:      command.OpCreate,
		AggID:   "si-1",
		Payload: &staticLineageItem{Name: "Item 1"},
	})
	if err != nil {
		t.Fatal(err)
	}

	e := fakeBackedAdminExt(t, world)
	h := buildHandler(t, e)

	// Without L0 digest: distill is pending with versionLag == truthVersion.
	rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/staticitem/"+res.AggID, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("pending status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var gotPending lineageResponse
	if err = json.Unmarshal(rec.Body.Bytes(), &gotPending); err != nil {
		t.Fatal(err)
	}
	dp := stagesByPlane(t, gotPending.Stages)["distill"]
	if dp.Status != "pending" || dp.VersionLag != res.Version {
		t.Fatalf("expected distill pending lag=%d, got %+v", res.Version, dp)
	}

	// Seed L0 digest row at matching version with contentHash & semHash.
	leafID := agent.L0ID("staticitem", res.AggID)
	if _, err = exec.Exec(ctx, command.Command{
		Entity: agent.DigestEntity,
		Op:     command.OpUpsert,
		AggID:  leafID,
		Payload: &domain.DigestNode{
			ID: leafID, Version: res.Version, Level: agent.LevelEntity, Kind: agent.KindEntityNode,
			SourceKind: "staticitem", SourceID: res.AggID,
			ContentHash: "ch-si-1", SemHash: "00000000000000aa",
			ChildIDs: []string{}, ParentIDs: []string{},
		},
	}); err != nil {
		t.Fatal(err)
	}

	rec2 := doInProcess(t, h, http.MethodGet, "/admin/lineage/staticitem/"+res.AggID, nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("synced status = %d, body = %s", rec2.Code, rec2.Body.String())
	}
	var gotSynced lineageResponse
	if err = json.Unmarshal(rec2.Body.Bytes(), &gotSynced); err != nil {
		t.Fatal(err)
	}
	ds := stagesByPlane(t, gotSynced.Stages)["distill"]
	if ds.Status != "synced" || ds.Detail["contentHash"] != "ch-si-1" {
		t.Fatalf("expected distill synced with contentHash ch-si-1, got %+v", ds)
	}
}

func TestLineage_VectorPendingAndUnavailable(t *testing.T) {
	reg := registry.New()
	if err := reg.Register(searchableWidgetSpec()); err != nil {
		t.Fatal(err)
	}
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	world := fabriqtest.NewWorld(reg)
	exec, err := command.NewExecutor(reg, world.Store)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := tenant.WithTenant(t.Context(), testTenantID)
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Exec(ctx, command.Command{
		Entity: "widget", Op: command.OpCreate, Payload: map[string]any{"name": "Bare", "colour": "gray"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// No vector upserted -> pending.
	e := fakeBackedAdminExt(t, world)
	h := buildHandler(t, e)
	rec := doInProcess(t, h, http.MethodGet, "/admin/lineage/widget/"+res.AggID, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var gotPending lineageResponse
	if err = json.Unmarshal(rec.Body.Bytes(), &gotPending); err != nil {
		t.Fatal(err)
	}
	vp := stagesByPlane(t, gotPending.Stages)["vector"]
	if vp.Status != "pending" || vp.VersionLag != 1 {
		t.Fatalf("expected vector pending lag=1, got %+v", vp)
	}

	// Unconfigured vector port -> unavailable.
	e2 := fakeBackedAdminExt(t, world)
	e2.fabric = lineageFabricOverride{Fabric: e2.fabric, vec: unconfiguredVector{}}
	h2 := buildHandler(t, e2)
	rec2 := doInProcess(t, h2, http.MethodGet, "/admin/lineage/widget/"+res.AggID, nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec2.Code, rec2.Body.String())
	}
	var gotUnavail lineageResponse
	if err = json.Unmarshal(rec2.Body.Bytes(), &gotUnavail); err != nil {
		t.Fatal(err)
	}
	if vu := stagesByPlane(t, gotUnavail.Stages)["vector"]; vu.Status != "unavailable" {
		t.Fatalf("expected vector unavailable, got %+v", vu)
	}
}

func TestLineage_MissingTenant(t *testing.T) {
	world, id := buildLineageWorld(t)
	e := NewAdminAPI(nil)
	e.fabric = fabriqtest.NewFabric(world)
	e.reg = world.Registry
	h := buildHandler(t, e)

	req := httptest.NewRequest(http.MethodGet, "/admin/lineage/widget/"+id, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400, body = %s", rec.Code, rec.Body.String())
	}
}

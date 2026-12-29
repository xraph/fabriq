package adminapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/reactor"
)

type noopReactorSource struct{}

func (noopReactorSource) EnsureGroup(context.Context, string) error { return nil }
func (noopReactorSource) Consume(ctx context.Context, _, _ string, _ func(string, event.Envelope) error) error {
	<-ctx.Done()
	return ctx.Err()
}

func serveJSON(t *testing.T, h http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(buf)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set(testTenantHeader, testTenantID)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestReactors_NotConfiguredReturns501(t *testing.T) {
	world := buildTestWorld(t)
	e := fakeBackedAdminExt(t, world)
	h := buildHandler(t, e)

	rec := serveJSON(t, h, http.MethodGet, "/admin/reactors", nil)
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", rec.Code)
	}
}

func TestReactors_ListDLQAndReplay(t *testing.T) {
	receipts := reactor.NewMemoryReceiptStore()
	dlq := reactor.NewMemoryDLQStore()
	var fail atomic.Bool
	fail.Store(true)

	runner, err := reactor.NewRunner(reactor.Spec{
		Name:       "order-email",
		EventTypes: []string{"order.created"},
		Retry:      reactor.RetryPolicy{MaxAttempts: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Multiplier: 1},
		Handle: func(context.Context, event.Envelope) error {
			if fail.Load() {
				return errors.New("smtp error")
			}
			return nil
		},
	}, noopReactorSource{}, receipts, dlq, reactor.WithSleep(func(context.Context, time.Duration) error { return nil }))
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	env := event.Envelope{
		ID: event.NewID(), TenantID: testTenantID, Aggregate: "order", AggID: "O1",
		Version: 1, Type: "order.created", At: time.Now().UTC(), PayloadSchemaVersion: 1, Payload: json.RawMessage(`{}`),
	}
	if err := runner.Handle(context.Background(), "5-0", env); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	mgr := reactor.NewManager()
	if err := mgr.Register(runner); err != nil {
		t.Fatalf("Register: %v", err)
	}

	world := buildTestWorld(t)
	e := fakeBackedAdminExt(t, world, WithReactors(mgr))
	h := buildHandler(t, e)

	// GET /admin/reactors
	rec := serveJSON(t, h, http.MethodGet, "/admin/reactors", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list reactors status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var listResp reactorsListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode reactors: %v", err)
	}
	if len(listResp.Reactors) != 1 || listResp.Reactors[0].Name != "order-email" || listResp.Reactors[0].DLQPending != 1 {
		t.Fatalf("unexpected reactors response: %+v", listResp)
	}

	// GET /admin/reactors/order-email/dlq
	dlqRec := serveJSON(t, h, http.MethodGet, "/admin/reactors/order-email/dlq?status=pending", nil)
	if dlqRec.Code != http.StatusOK {
		t.Fatalf("list dlq status = %d, body = %s", dlqRec.Code, dlqRec.Body.String())
	}
	var dlqList reactorDLQListResponse
	if err := json.Unmarshal(dlqRec.Body.Bytes(), &dlqList); err != nil {
		t.Fatalf("decode dlq: %v", err)
	}
	if len(dlqList.Items) != 1 {
		t.Fatalf("dlq items = %d, want 1", len(dlqList.Items))
	}
	dlqID := dlqList.Items[0].ID

	// POST /admin/reactors/order-email/dlq/{id}/replay
	fail.Store(false)
	replayRec := serveJSON(t, h, http.MethodPost, "/admin/reactors/order-email/dlq/"+dlqID+"/replay", map[string]any{})
	if replayRec.Code != http.StatusOK {
		t.Fatalf("replay status = %d, body = %s", replayRec.Code, replayRec.Body.String())
	}
	var replayed reactorDLQReplayResponse
	if err := json.Unmarshal(replayRec.Body.Bytes(), &replayed); err != nil {
		t.Fatalf("decode replay: %v", err)
	}
	if replayed.Entry.Status != reactor.DLQStatusReplayed {
		t.Fatalf("replayed status = %q, want replayed", replayed.Entry.Status)
	}

	// Unknown reactor returns 404.
	missRec := serveJSON(t, h, http.MethodGet, "/admin/reactors/unknown/dlq", nil)
	if missRec.Code != http.StatusNotFound {
		t.Fatalf("unknown reactor status = %d, want 404", missRec.Code)
	}
}

type failingReactorService struct{ err error }

func (f failingReactorService) List() []reactor.Status {
	return []reactor.Status{{Name: "broken"}}
}
func (f failingReactorService) ListDLQ(context.Context, string, reactor.DLQFilter) ([]reactor.DLQEntry, error) {
	return nil, f.err
}
func (f failingReactorService) CountDLQ(context.Context, string, string, reactor.DLQStatus) (int64, error) {
	return 0, f.err
}
func (f failingReactorService) ReplayDLQ(context.Context, string, string, string) (reactor.DLQEntry, error) {
	return reactor.DLQEntry{}, f.err
}

func TestReactors_StoreErrorSanitized(t *testing.T) {
	world := buildTestWorld(t)
	e := fakeBackedAdminExt(t, world, WithReactors(failingReactorService{
		err: errors.New("pgdriver: SQLSTATE 08006 connection failure"),
	}))
	h := buildHandler(t, e)

	rec := serveJSON(t, h, http.MethodGet, "/admin/reactors/broken/dlq", nil)
	body := rec.Body.String()
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", rec.Code, body)
	}
	if strings.Contains(body, "pgdriver") || strings.Contains(body, "SQLSTATE") {
		t.Fatalf("response leaked driver text: %s", body)
	}

	// Already-replayed structured conflict maps to 409.
	e2 := fakeBackedAdminExt(t, world, WithReactors(failingReactorService{
		err: fabriqerr.New(fabriqerr.CodeAlreadyExists, "DLQ entry already replayed."),
	}))
	h2 := buildHandler(t, e2)
	rec2 := serveJSON(t, h2, http.MethodPost, "/admin/reactors/broken/dlq/id-1/replay", map[string]any{})
	if rec2.Code != http.StatusConflict {
		t.Fatalf("already-replayed status = %d, want 409", rec2.Code)
	}
}

func TestReactors_ListDLQMaxLimitPagination(t *testing.T) {
	dlq := reactor.NewMemoryDLQStore()
	receipts := reactor.NewMemoryReceiptStore()
	runner, err := reactor.NewRunner(reactor.Spec{
		Name:   "paged",
		Handle: func(context.Context, event.Envelope) error { return nil },
	}, noopReactorSource{}, receipts, dlq)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	for i := 0; i < reactor.MaxDLQLimit+1; i++ {
		env := event.Envelope{
			ID: event.NewID(), TenantID: testTenantID, Aggregate: "order", AggID: "O",
			Version: 1, Type: "order.created", At: time.Now().UTC(), PayloadSchemaVersion: 1, Payload: json.RawMessage(`{}`),
		}
		if perr := dlq.Park(context.Background(), reactor.DLQEntry{
			ID: event.NewID(), Reactor: "paged", TenantID: testTenantID, EventID: env.ID,
			Aggregate: env.Aggregate, AggID: env.AggID, Version: 1, EventType: env.Type, Envelope: env,
		}); perr != nil {
			t.Fatalf("Park %d: %v", i, perr)
		}
	}
	mgr := reactor.NewManager()
	if err := mgr.Register(runner); err != nil {
		t.Fatalf("Register: %v", err)
	}
	world := buildTestWorld(t)
	h := buildHandler(t, fakeBackedAdminExt(t, world, WithReactors(mgr)))

	rec := serveJSON(t, h, http.MethodGet, "/admin/reactors/paged/dlq?limit=200", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var got reactorDLQListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got.Items) != 200 || got.NextCursor == "" {
		t.Fatalf("items=%d nextCursor=%q, want 200 and non-empty cursor", len(got.Items), got.NextCursor)
	}
}

func TestReactors_AuthorizerEnforced(t *testing.T) {
	world := buildTestWorld(t)
	mgr := reactor.NewManager()

	denyRead := AuthorizerFunc(func(_ context.Context, capName string) (bool, error) {
		return capName != "reactors.read", nil
	})
	hRead := buildHandler(t, fakeBackedAdminExt(t, world, WithReactors(mgr), WithAuthorizer(denyRead)))
	if rec := serveJSON(t, hRead, http.MethodGet, "/admin/reactors", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("GET /admin/reactors denied status = %d, want 403", rec.Code)
	}
	if rec := serveJSON(t, hRead, http.MethodGet, "/admin/reactors/any/dlq", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("GET /admin/reactors/any/dlq denied status = %d, want 403", rec.Code)
	}

	denyAdmin := AuthorizerFunc(func(_ context.Context, capName string) (bool, error) {
		return capName != "reactors.admin", nil
	})
	hAdmin := buildHandler(t, fakeBackedAdminExt(t, world, WithReactors(mgr), WithAuthorizer(denyAdmin)))
	if rec := serveJSON(t, hAdmin, http.MethodPost, "/admin/reactors/any/dlq/id-1/replay", map[string]any{}); rec.Code != http.StatusForbidden {
		t.Fatalf("POST replay denied status = %d, want 403", rec.Code)
	}

	errAuth := AuthorizerFunc(func(_ context.Context, _ string) (bool, error) {
		return false, errors.New("authz unavailable")
	})
	hErr := buildHandler(t, fakeBackedAdminExt(t, world, WithReactors(mgr), WithAuthorizer(errAuth)))
	if rec := serveJSON(t, hErr, http.MethodGet, "/admin/reactors", nil); rec.Code != http.StatusInternalServerError {
		t.Fatalf("GET /admin/reactors authz err status = %d, want 500", rec.Code)
	}
	if rec := serveJSON(t, hErr, http.MethodPost, "/admin/reactors/any/dlq/id-1/replay", map[string]any{}); rec.Code != http.StatusInternalServerError {
		t.Fatalf("POST replay authz err status = %d, want 500", rec.Code)
	}
}

func TestReactors_CapabilitiesAndValidation(t *testing.T) {
	receipts := reactor.NewMemoryReceiptStore()
	dlq := reactor.NewMemoryDLQStore()
	runner, err := reactor.NewRunner(reactor.Spec{
		Name:   "order-email",
		Handle: func(context.Context, event.Envelope) error { return nil },
	}, noopReactorSource{}, receipts, dlq)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	mgr := reactor.NewManager()
	if err := mgr.Register(runner); err != nil {
		t.Fatalf("Register: %v", err)
	}

	world := buildTestWorld(t)

	// Deny reactors.read -> 403 on GET /admin/reactors and GET /admin/reactors/:name/dlq.
	denyRead := fakeBackedAdminExt(t, world, WithReactors(mgr), WithAuthorizer(AuthorizerFunc(func(_ context.Context, capName string) (bool, error) {
		return capName != "reactors.read", nil
	})))
	hRead := buildHandler(t, denyRead)
	if rec := serveJSON(t, hRead, http.MethodGet, "/admin/reactors", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("GET /admin/reactors status = %d, want 403", rec.Code)
	}
	if rec := serveJSON(t, hRead, http.MethodGet, "/admin/reactors/order-email/dlq", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("GET /admin/reactors/order-email/dlq status = %d, want 403", rec.Code)
	}

	// Deny reactors.admin -> 403 on POST /admin/reactors/:name/dlq/:id/replay.
	denyAdmin := fakeBackedAdminExt(t, world, WithReactors(mgr), WithAuthorizer(AuthorizerFunc(func(_ context.Context, capName string) (bool, error) {
		return capName != "reactors.admin", nil
	})))
	hAdmin := buildHandler(t, denyAdmin)
	if rec := serveJSON(t, hAdmin, http.MethodPost, "/admin/reactors/order-email/dlq/id-1/replay", map[string]any{}); rec.Code != http.StatusForbidden {
		t.Fatalf("POST replay status = %d, want 403", rec.Code)
	}

	// Validation: invalid status and limit return 400.
	hOK := buildHandler(t, fakeBackedAdminExt(t, world, WithReactors(mgr)))
	if rec := serveJSON(t, hOK, http.MethodGet, "/admin/reactors/order-email/dlq?status=bogus", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid status code = %d, want 400", rec.Code)
	}
	if rec := serveJSON(t, hOK, http.MethodGet, "/admin/reactors/order-email/dlq?limit=0", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid limit code = %d, want 400", rec.Code)
	}
}

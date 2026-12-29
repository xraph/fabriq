package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// HeaderBookmark is the HTTP header used to carry opaque causal bookmarks
// between clients and the HTTP gateway.
const HeaderBookmark = "X-Fabriq-Bookmark"

const (
	defaultHTTPBudget   = 2000
	defaultHTTPRecallK  = 10
	defaultMaxBodyBytes = 1 << 20 // 1 MiB
)

type bookmarkCtxKey struct{}

// Bookmark is the causal watermark encoded in X-Fabriq-Bookmark after a write.
type Bookmark struct {
	AggID   string `json:"agg_id"`
	Version int64  `json:"version"`
	EventID string `json:"event_id"`
}

// EncodeBookmark serializes a Bookmark as a URL-safe base64 token without padding.
func EncodeBookmark(b Bookmark) (string, error) {
	raw, err := json.Marshal(b)
	if err != nil {
		return "", fmt.Errorf("gateway: encode bookmark: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// DecodeBookmark parses a token produced by EncodeBookmark.
func DecodeBookmark(token string) (Bookmark, error) {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(token))
	if err != nil {
		return Bookmark{}, fmt.Errorf("gateway: decode bookmark: %w", err)
	}
	var b Bookmark
	if unmarshalErr := json.Unmarshal(raw, &b); unmarshalErr != nil {
		return Bookmark{}, fmt.Errorf("gateway: decode bookmark payload: %w", unmarshalErr)
	}
	if b.AggID == "" && b.EventID == "" && b.Version == 0 {
		return Bookmark{}, fmt.Errorf("gateway: empty bookmark payload")
	}
	return b, nil
}

// WithBookmark attaches a bookmark token to ctx for downstream handlers or middleware.
func WithBookmark(ctx context.Context, token string) context.Context {
	if token == "" {
		return ctx
	}
	return context.WithValue(ctx, bookmarkCtxKey{}, token)
}

// BookmarkFromContext returns the bookmark token stamped on ctx, or "".
func BookmarkFromContext(ctx context.Context) string {
	tok, _ := ctx.Value(bookmarkCtxKey{}).(string)
	return tok
}

// Recaller is the minimal recall surface the HTTP gateway invokes for
// POST /api/v1/recall. *agent.Toolkit satisfies it directly.
type Recaller interface {
	Recall(ctx context.Context, req agent.RecallRequest) (agent.ContextPack, error)
}

// RegroundHTTPRequest is the JSON request body for POST /api/v1/reground.
type RegroundHTTPRequest struct {
	Cursor string `json:"cursor,omitempty"`
	Scope  string `json:"scope,omitempty"`
	Budget int    `json:"budget,omitempty"`
}

// SessionResumer serves incremental Merkle-diff re-grounding for POST /api/v1/reground.
type SessionResumer interface {
	Reground(ctx context.Context, req RegroundHTTPRequest) (agent.RegroundDelta, error)
}

// HTTPConfig configures the application-facing JSON HTTP gateway.
type HTTPConfig struct {
	// Fabric serves command execution and relational reads. Required.
	Fabric query.Fabric
	// Registry inspects entity specs (dynamic vs typed struct bindings and
	// default recall entities). Optional when only executing untyped ops that
	// do not require model allocation, though strongly recommended.
	Registry *registry.Registry
	// Recaller serves POST /api/v1/recall. When nil, the endpoint returns 501.
	Recaller Recaller
	// Resumer serves POST /api/v1/reground. When nil, the endpoint returns 501.
	Resumer SessionResumer
	// AuthFunc resolves and stamps tenant (and optional scope) onto the request
	// context from validated credentials. When nil, callers must wrap the
	// handler in auth middleware that calls tenant.WithTenant.
	AuthFunc func(r *http.Request) (context.Context, error)
	// MaxBodyBytes bounds JSON request body size. Defaults to 1 MiB.
	MaxBodyBytes int64
}

// ExecRequest is the JSON request body for POST /api/v1/exec and each item in
// POST /api/v1/exec-batch.
type ExecRequest struct {
	Entity          string          `json:"entity"`
	Op              string          `json:"op"`
	AggID           string          `json:"agg_id,omitempty"`
	Payload         json.RawMessage `json:"payload,omitempty"`
	Patch           map[string]any  `json:"patch,omitempty"`
	ExpectedVersion *int64          `json:"expected_version,omitempty"`
	SkipTypeCheck   bool            `json:"skip_type_check,omitempty"`
	IdempotencyKey  string          `json:"idempotency_key,omitempty"`
	ActorID         string          `json:"actor_id,omitempty"`
	CausationID     string          `json:"causation_id,omitempty"`
	CorrelationID   string          `json:"correlation_id,omitempty"`
}

// ExecResponse is the JSON response for POST /api/v1/exec.
type ExecResponse struct {
	AggID    string `json:"agg_id"`
	Version  int64  `json:"version"`
	EventID  string `json:"event_id"`
	Bookmark string `json:"bookmark"`
}

// ExecBatchRequest is the JSON request body for POST /api/v1/exec-batch.
type ExecBatchRequest struct {
	Commands []ExecRequest `json:"commands"`
}

// ExecBatchResponse is the JSON response for POST /api/v1/exec-batch.
type ExecBatchResponse struct {
	Results  []ExecResponse `json:"results"`
	Bookmark string         `json:"bookmark,omitempty"`
}

// FilterCond is the stable lowercase JSON shape for a query.Cond predicate.
type FilterCond struct {
	Column string       `json:"column,omitempty"`
	Op     string       `json:"op,omitempty"`
	Value  any          `json:"value,omitempty"`
	Or     []FilterCond `json:"or,omitempty"`
}

func toQueryWhere(conds []FilterCond) query.Where {
	if len(conds) == 0 {
		return nil
	}
	out := make(query.Where, len(conds))
	for i, c := range conds {
		qc := query.Cond{
			Column: c.Column,
			Op:     query.Op(c.Op),
			Value:  c.Value,
		}
		if len(c.Or) > 0 {
			qc.Or = toQueryWhere(c.Or)
		}
		out[i] = qc
	}
	return out
}

// QueryGetRequest is the JSON request body for POST /api/v1/query/get.
type QueryGetRequest struct {
	Entity string `json:"entity"`
	ID     string `json:"id"`
}

// QueryGetResponse is the JSON response for POST /api/v1/query/get.
type QueryGetResponse struct {
	Entity string `json:"entity"`
	ID     string `json:"id"`
	Row    any    `json:"row"`
}

// QueryListRequest is the JSON request body for POST /api/v1/query/list.
type QueryListRequest struct {
	Entity  string       `json:"entity"`
	Where   []FilterCond `json:"where,omitempty"`
	OrderBy string       `json:"order_by,omitempty"`
	Limit   int          `json:"limit,omitempty"`
	Offset  int          `json:"offset,omitempty"`
}

// QueryListResponse is the JSON response for POST /api/v1/query/list.
type QueryListResponse struct {
	Entity string `json:"entity"`
	Rows   any    `json:"rows"`
	Count  int    `json:"count"`
}

// RecallHTTPRequest is the JSON request body for POST /api/v1/recall.
type RecallHTTPRequest struct {
	Query    string         `json:"query"`
	Budget   int            `json:"budget,omitempty"`
	Entities []string       `json:"entities,omitempty"`
	K        int            `json:"k,omitempty"`
	Hops     int            `json:"hops,omitempty"`
	Filters  []FilterCond   `json:"filters,omitempty"`
	Altitude agent.Altitude `json:"altitude,omitempty"`
	Format   string         `json:"format,omitempty"`
	Explain  bool           `json:"explain,omitempty"`
}

type httpErrorBody struct {
	Error httpErrorPayload `json:"error"`
}

type httpErrorPayload struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Entity    string         `json:"entity,omitempty"`
	ID        string         `json:"id,omitempty"`
	Op        string         `json:"op,omitempty"`
	Retryable bool           `json:"retryable"`
	Meta      fabriqerr.Meta `json:"meta,omitempty"`
}

// HTTPHandler serves the /api/v1 JSON endpoints over net/http.
type HTTPHandler struct {
	cfg HTTPConfig
	mux *http.ServeMux
}

// NewHTTPHandler constructs an application-facing HTTP JSON gateway handler.
func NewHTTPHandler(cfg HTTPConfig) (*HTTPHandler, error) {
	if cfg.Fabric == nil {
		return nil, fmt.Errorf("gateway: HTTPConfig requires a non-nil Fabric")
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}
	h := &HTTPHandler{cfg: cfg, mux: http.NewServeMux()}
	h.mux.HandleFunc("POST /api/v1/exec", h.handleExec)
	h.mux.HandleFunc("POST /api/v1/exec-batch", h.handleExecBatch)
	h.mux.HandleFunc("POST /api/v1/query/get", h.handleQueryGet)
	h.mux.HandleFunc("POST /api/v1/query/list", h.handleQueryList)
	h.mux.HandleFunc("POST /api/v1/recall", h.handleRecall)
	h.mux.HandleFunc("POST /api/v1/reground", h.handleReground)
	return h, nil
}

// ServeHTTP dispatches HTTP requests to the registered gateway routes.
func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

func (h *HTTPHandler) prepareContext(w http.ResponseWriter, r *http.Request) (context.Context, string, bool) {
	ctx := r.Context()
	if h.cfg.AuthFunc != nil {
		authCtx, authErr := h.cfg.AuthFunc(r)
		if authErr != nil {
			writeHTTPError(w, fabriqerr.New(fabriqerr.CodeUnauthorized, fabriqerr.SafeMessage(fabriqerr.CodeUnauthorized)))
			return nil, "", false
		}
		ctx = authCtx
	}
	if _, tenantErr := tenant.FromContext(ctx); tenantErr != nil {
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeUnauthorized, fabriqerr.SafeMessage(fabriqerr.CodeUnauthorized)))
		return nil, "", false
	}
	bm := strings.TrimSpace(r.Header.Get(HeaderBookmark))
	if bm != "" {
		ctx = WithBookmark(ctx, bm)
		ctx = command.WithBookmark(ctx, bm)
	}
	return ctx, bm, true
}

func (h *HTTPHandler) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, h.cfg.MaxBodyBytes)
	if decErr := json.NewDecoder(r.Body).Decode(dst); decErr != nil {
		var maxErr *http.MaxBytesError
		if errors.As(decErr, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, httpErrorBody{Error: httpErrorPayload{
				Code:    string(fabriqerr.CodeInvalidInput),
				Message: "Request body exceeds maximum allowed size.",
			}})
			return false
		}
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeInvalidInput, "Invalid JSON request body."))
		return false
	}
	return true
}

func (h *HTTPHandler) parseCommand(req ExecRequest) (command.Command, error) {
	if req.Entity == "" {
		return command.Command{}, fabriqerr.New(fabriqerr.CodeInvalidInput, "Field 'entity' is required.")
	}
	op, opErr := parseCommandOp(req.Op)
	if opErr != nil {
		return command.Command{}, opErr
	}
	cmd := command.Command{
		Entity:          req.Entity,
		Op:              op,
		AggID:           req.AggID,
		ExpectedVersion: req.ExpectedVersion,
		SkipTypeCheck:   req.SkipTypeCheck,
		IdempotencyKey:  req.IdempotencyKey,
		ActorID:         req.ActorID,
		CausationID:     req.CausationID,
		CorrelationID:   req.CorrelationID,
	}
	if op == command.OpDelete {
		return cmd, nil
	}
	if op == command.OpPatch {
		if len(req.Patch) == 0 {
			return command.Command{}, fabriqerr.New(fabriqerr.CodeInvalidInput, "Field 'patch' is required for patch commands.")
		}
		cmd.Patch = req.Patch
		return cmd, nil
	}
	trimmed := strings.TrimSpace(string(req.Payload))
	if trimmed == "" || trimmed == "null" {
		return command.Command{}, fabriqerr.New(fabriqerr.CodeInvalidInput, "Field 'payload' is required.")
	}
	if h.cfg.Registry != nil {
		ent, ok := h.cfg.Registry.Get(req.Entity)
		if !ok {
			return command.Command{}, fabriqerr.New(fabriqerr.CodeInvalidInput, "Unknown entity type.", fabriqerr.WithEntity(req.Entity, ""))
		}
		if !ent.Binding.IsDynamic() {
			model := ent.Binding.NewModel()
			if unmarshalErr := json.Unmarshal(req.Payload, model); unmarshalErr != nil {
				return command.Command{}, fabriqerr.New(fabriqerr.CodeInvalidInput, "Invalid entity payload.", fabriqerr.WithEntity(req.Entity, req.AggID))
			}
			cmd.Payload = model
			return cmd, nil
		}
	}
	var payload map[string]any
	if unmarshalErr := json.Unmarshal(req.Payload, &payload); unmarshalErr != nil {
		return command.Command{}, fabriqerr.New(fabriqerr.CodeInvalidInput, "Payload must be a JSON object.", fabriqerr.WithEntity(req.Entity, req.AggID))
	}
	cmd.Payload = payload
	return cmd, nil
}

func parseCommandOp(raw string) (command.Op, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "create":
		return command.OpCreate, nil
	case "update":
		return command.OpUpdate, nil
	case "patch":
		return command.OpPatch, nil
	case "delete":
		return command.OpDelete, nil
	case "upsert":
		return command.OpUpsert, nil
	default:
		return 0, fabriqerr.New(fabriqerr.CodeInvalidInput, fmt.Sprintf("Unknown command op %q.", raw))
	}
}

func toExecResponse(res command.Result) (ExecResponse, error) {
	bm, err := EncodeBookmark(Bookmark{
		AggID:   res.AggID,
		Version: res.Version,
		EventID: res.EventID,
	})
	if err != nil {
		return ExecResponse{}, err
	}
	return ExecResponse{
		AggID:    res.AggID,
		Version:  res.Version,
		EventID:  res.EventID,
		Bookmark: bm,
	}, nil
}

func (h *HTTPHandler) handleExec(w http.ResponseWriter, r *http.Request) {
	ctx, _, ok := h.prepareContext(w, r)
	if !ok {
		return
	}
	var req ExecRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	cmd, cmdErr := h.parseCommand(req)
	if cmdErr != nil {
		writeHTTPError(w, cmdErr)
		return
	}
	res, execErr := h.cfg.Fabric.Exec(ctx, cmd)
	if execErr != nil {
		writeHTTPError(w, execErr)
		return
	}
	resp, bmErr := toExecResponse(res)
	if bmErr != nil {
		writeHTTPError(w, bmErr)
		return
	}
	w.Header().Set(HeaderBookmark, resp.Bookmark)
	writeJSON(w, http.StatusOK, resp)
}

func (h *HTTPHandler) handleExecBatch(w http.ResponseWriter, r *http.Request) {
	ctx, inBM, ok := h.prepareContext(w, r)
	if !ok {
		return
	}
	var req ExecBatchRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	cmds := make([]command.Command, len(req.Commands))
	for i, c := range req.Commands {
		parsed, parseErr := h.parseCommand(c)
		if parseErr != nil {
			writeHTTPError(w, parseErr)
			return
		}
		cmds[i] = parsed
	}
	results, execErr := h.cfg.Fabric.ExecBatch(ctx, cmds)
	if execErr != nil {
		writeHTTPError(w, execErr)
		return
	}
	out := make([]ExecResponse, len(results))
	lastBM := inBM
	for i, res := range results {
		resp, bmErr := toExecResponse(res)
		if bmErr != nil {
			writeHTTPError(w, bmErr)
			return
		}
		out[i] = resp
		lastBM = resp.Bookmark
	}
	if lastBM != "" {
		w.Header().Set(HeaderBookmark, lastBM)
	}
	writeJSON(w, http.StatusOK, ExecBatchResponse{
		Results:  out,
		Bookmark: lastBM,
	})
}

func (h *HTTPHandler) lookupEntity(name string) (*registry.Entity, error) {
	if h.cfg.Registry == nil {
		return nil, fabriqerr.New(fabriqerr.CodeNotConfigured, "Registry is not configured for query decoding.")
	}
	ent, ok := h.cfg.Registry.Get(name)
	if !ok {
		return nil, fabriqerr.New(fabriqerr.CodeInvalidInput, "Unknown entity type.", fabriqerr.WithEntity(name, ""))
	}
	return ent, nil
}

func (h *HTTPHandler) handleQueryGet(w http.ResponseWriter, r *http.Request) {
	ctx, inBM, ok := h.prepareContext(w, r)
	if !ok {
		return
	}
	var req QueryGetRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	if req.Entity == "" || req.ID == "" {
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeInvalidInput, "Fields 'entity' and 'id' are required."))
		return
	}
	ent, entErr := h.lookupEntity(req.Entity)
	if entErr != nil {
		writeHTTPError(w, entErr)
		return
	}

	var row any
	if ent.Binding.IsDynamic() {
		var rows []map[string]any
		if getErr := h.cfg.Fabric.Relational().GetMany(ctx, req.Entity, []string{req.ID}, &rows); getErr != nil {
			writeHTTPError(w, getErr)
			return
		}
		if len(rows) == 0 {
			writeHTTPError(w, &fabriqerr.NotFoundError{Entity: req.Entity, ID: req.ID})
			return
		}
		row = rows[0]
	} else {
		model := ent.Binding.NewModel()
		if getErr := h.cfg.Fabric.Relational().Get(ctx, req.Entity, req.ID, model); getErr != nil {
			writeHTTPError(w, getErr)
			return
		}
		row = model
	}

	if inBM != "" {
		w.Header().Set(HeaderBookmark, inBM)
	}
	writeJSON(w, http.StatusOK, QueryGetResponse{
		Entity: req.Entity,
		ID:     req.ID,
		Row:    row,
	})
}

func (h *HTTPHandler) handleQueryList(w http.ResponseWriter, r *http.Request) {
	ctx, inBM, ok := h.prepareContext(w, r)
	if !ok {
		return
	}
	var req QueryListRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	if req.Entity == "" {
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeInvalidInput, "Field 'entity' is required."))
		return
	}
	ent, entErr := h.lookupEntity(req.Entity)
	if entErr != nil {
		writeHTTPError(w, entErr)
		return
	}
	lq := query.ListQuery{
		Where:   toQueryWhere(req.Where),
		OrderBy: req.OrderBy,
		Limit:   req.Limit,
		Offset:  req.Offset,
	}

	var rowsVal any
	var count int
	if ent.Binding.IsDynamic() {
		rows := []map[string]any{}
		if listErr := h.cfg.Fabric.Relational().List(ctx, req.Entity, lq, &rows); listErr != nil {
			writeHTTPError(w, listErr)
			return
		}
		rowsVal = rows
		count = len(rows)
	} else {
		sliceType := reflect.SliceOf(ent.Binding.ModelType())
		slicePtr := reflect.New(sliceType)
		if listErr := h.cfg.Fabric.Relational().List(ctx, req.Entity, lq, slicePtr.Interface()); listErr != nil {
			writeHTTPError(w, listErr)
			return
		}
		elem := slicePtr.Elem()
		if elem.IsNil() {
			elem.Set(reflect.MakeSlice(sliceType, 0, 0))
		}
		rowsVal = elem.Interface()
		count = elem.Len()
	}

	if inBM != "" {
		w.Header().Set(HeaderBookmark, inBM)
	}
	writeJSON(w, http.StatusOK, QueryListResponse{
		Entity: req.Entity,
		Rows:   rowsVal,
		Count:  count,
	})
}

func (h *HTTPHandler) handleRecall(w http.ResponseWriter, r *http.Request) {
	ctx, inBM, ok := h.prepareContext(w, r)
	if !ok {
		return
	}
	if h.cfg.Recaller == nil {
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeNotConfigured, "Recall is not configured."))
		return
	}
	var req RecallHTTPRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	if req.Query == "" {
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeInvalidInput, "Field 'query' is required."))
		return
	}
	budget := req.Budget
	if budget == 0 {
		budget = defaultHTTPBudget
	}
	if budget < 0 {
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeInvalidInput, "Field 'budget' must be positive."))
		return
	}
	k := req.K
	if k <= 0 {
		k = defaultHTTPRecallK
	}
	entities := req.Entities
	if len(entities) == 0 && h.cfg.Registry != nil {
		for _, ent := range h.cfg.Registry.All() {
			if ent.Spec.Name == agent.DigestEntity {
				continue
			}
			entities = append(entities, ent.Spec.Name)
		}
	}
	if len(entities) == 0 {
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeInvalidInput, "Field 'entities' is required."))
		return
	}

	pack, recallErr := h.cfg.Recaller.Recall(ctx, agent.RecallRequest{
		Query:    req.Query,
		Budget:   budget,
		Entities: entities,
		K:        k,
		Hops:     req.Hops,
		Filters:  toQueryWhere(req.Filters),
		Altitude: req.Altitude,
		Explain:  req.Explain,
	})
	if recallErr != nil {
		writeHTTPError(w, recallErr)
		return
	}
	if pack.Items == nil {
		pack.Items = []agent.ContextItem{}
	}
	for i := range pack.Items {
		if pack.Items[i].Source == nil {
			pack.Items[i].Source = []string{}
		}
	}
	if pack.Warnings == nil {
		pack.Warnings = []string{}
	}
	switch strings.ToLower(strings.TrimSpace(req.Format)) {
	case "markdown":
		pack.Formatted = pack.FormatMarkdown(agent.WithRegistry(h.cfg.Registry))
	case "xml":
		pack.Formatted = pack.FormatXML(agent.WithRegistry(h.cfg.Registry))
	}
	if inBM != "" {
		w.Header().Set(HeaderBookmark, inBM)
	}
	writeJSON(w, http.StatusOK, pack)
}

func (h *HTTPHandler) handleReground(w http.ResponseWriter, r *http.Request) {
	ctx, inBM, ok := h.prepareContext(w, r)
	if !ok {
		return
	}
	if h.cfg.Resumer == nil {
		writeHTTPError(w, fabriqerr.New(fabriqerr.CodeNotConfigured, "Reground is not configured."))
		return
	}
	var req RegroundHTTPRequest
	if !h.decodeJSON(w, r, &req) {
		return
	}
	delta, err := h.cfg.Resumer.Reground(ctx, req)
	if err != nil {
		writeHTTPError(w, err)
		return
	}
	if delta.Changed == nil {
		delta.Changed = []agent.DigestDelta{}
	}
	if delta.Deleted == nil {
		delta.Deleted = []string{}
	}
	if inBM != "" {
		w.Header().Set(HeaderBookmark, inBM)
	}
	writeJSON(w, http.StatusOK, delta)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeHTTPError(w http.ResponseWriter, err error) {
	if errors.Is(err, tenant.ErrNoTenant) {
		writeJSON(w, http.StatusUnauthorized, httpErrorBody{Error: httpErrorPayload{
			Code:    string(fabriqerr.CodeUnauthorized),
			Message: fabriqerr.SafeMessage(fabriqerr.CodeUnauthorized),
		}})
		return
	}
	var nf *fabriqerr.NotFoundError
	if errors.As(err, &nf) {
		writeJSON(w, http.StatusNotFound, httpErrorBody{Error: httpErrorPayload{
			Code:    string(fabriqerr.CodeNotFound),
			Message: fabriqerr.SafeMessage(fabriqerr.CodeNotFound),
			Entity:  nf.Entity,
			ID:      nf.ID,
		}})
		return
	}
	var vc *fabriqerr.VersionConflictError
	if errors.As(err, &vc) {
		writeJSON(w, http.StatusConflict, httpErrorBody{Error: httpErrorPayload{
			Code:    string(fabriqerr.CodeVersionConflict),
			Message: fabriqerr.SafeMessage(fabriqerr.CodeVersionConflict),
			Entity:  vc.Aggregate,
			ID:      vc.AggID,
			Meta: fabriqerr.Meta{Detail: map[string]string{
				"expected": strconv.FormatInt(vc.Expected, 10),
				"actual":   strconv.FormatInt(vc.Actual, 10),
			}},
		}})
		return
	}
	if errors.Is(err, fabriqerr.ErrConflict) {
		writeJSON(w, http.StatusConflict, httpErrorBody{Error: httpErrorPayload{
			Code:    string(fabriqerr.CodeVersionConflict),
			Message: err.Error(),
		}})
		return
	}
	var fe *fabriqerr.Error
	if errors.As(err, &fe) {
		writeJSON(w, statusForCode(fe.Code), httpErrorBody{Error: httpErrorPayload{
			Code:      string(fe.Code),
			Message:   fe.Message,
			Entity:    fe.Entity,
			ID:        fe.ID,
			Op:        fe.Op,
			Retryable: fe.Retryable,
			Meta:      fe.Meta,
		}})
		return
	}
	if errors.Is(err, fabriqerr.ErrStoreNotConfigured) {
		writeJSON(w, http.StatusNotImplemented, httpErrorBody{Error: httpErrorPayload{
			Code:    string(fabriqerr.CodeNotConfigured),
			Message: fabriqerr.SafeMessage(fabriqerr.CodeNotConfigured),
		}})
		return
	}
	if errors.Is(err, fabriqerr.ErrQueryTimeout) {
		writeJSON(w, http.StatusGatewayTimeout, httpErrorBody{Error: httpErrorPayload{
			Code:    string(fabriqerr.CodeTimeout),
			Message: fabriqerr.SafeMessage(fabriqerr.CodeTimeout),
		}})
		return
	}
	writeJSON(w, http.StatusInternalServerError, httpErrorBody{Error: httpErrorPayload{
		Code:    string(fabriqerr.CodeInternal),
		Message: fabriqerr.SafeMessage(fabriqerr.CodeInternal),
	}})
}

func statusForCode(c fabriqerr.Code) int {
	switch c {
	case fabriqerr.CodeNotFound:
		return http.StatusNotFound
	case fabriqerr.CodeAlreadyExists, fabriqerr.CodeVersionConflict,
		fabriqerr.CodeConstraintViolation, fabriqerr.CodeSerialization:
		return http.StatusConflict
	case fabriqerr.CodeInvalidInput, fabriqerr.CodeSchemaMismatch:
		return http.StatusBadRequest
	case fabriqerr.CodeUnauthorized:
		return http.StatusUnauthorized
	case fabriqerr.CodePermissionDenied:
		return http.StatusForbidden
	case fabriqerr.CodeNotConfigured:
		return http.StatusNotImplemented
	case fabriqerr.CodeUnavailable:
		return http.StatusServiceUnavailable
	case fabriqerr.CodeTimeout:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

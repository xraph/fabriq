package adminapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strconv"
	"time"

	"github.com/xraph/forge"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

const maxLineageEvents = 20

// lineageStage reports propagation status and lag for one fabric plane.
type lineageStage struct {
	Plane        string         `json:"plane"`
	Status       string         `json:"status"` // synced | lagging | pending | unavailable | not_applicable | error
	Version      int64          `json:"version,omitempty"`
	VersionLag   int64          `json:"versionLag"`
	LagMS        *int64         `json:"lagMs,omitempty"`
	TargetName   string         `json:"targetName,omitempty"`
	EventVersion string         `json:"eventVersion,omitempty"`
	UpdatedAt    string         `json:"updatedAt,omitempty"`
	Message      string         `json:"message,omitempty"`
	Detail       map[string]any `json:"detail,omitempty"`
}

// lineageEvent captures one outbox event recorded for the inspected entity.
type lineageEvent struct {
	ID          string `json:"id"`
	Version     int64  `json:"version"`
	Type        string `json:"type"`
	At          string `json:"at"`
	Published   bool   `json:"published"`
	PublishedAt string `json:"publishedAt,omitempty"`
	StreamID    string `json:"streamId,omitempty"`
	RelayLagMS  *int64 `json:"relayLagMs,omitempty"`
}

// lineageResponse is the payload for GET {BasePath}/lineage/:entity/:id.
type lineageResponse struct {
	Entity        string         `json:"entity"`
	ID            string         `json:"id"`
	TruthVersion  int64          `json:"truthVersion"`
	OverallStatus string         `json:"overallStatus"` // synced | lagging | partial | error
	MaxVersionLag int64          `json:"maxVersionLag"`
	CheckedAt     string         `json:"checkedAt"`
	Stages        []lineageStage `json:"stages"`
	Events        []lineageEvent `json:"events"`
}

type lineageOutboxRow struct {
	ID          string `grove:"id"`
	Version     int64  `grove:"version"`
	Type        string `grove:"type"`
	At          string `grove:"at"`
	Published   bool   `grove:"published"`
	PublishedAt string `grove:"published_at"`
	StreamID    string `grove:"stream_id"`
}

func (c *adminController) registerLineageRoutes(r forge.Router) error {
	base := c.ext.cfg.BasePath
	opts := append([]forge.RouteOption{
		forge.WithName("fabriq.admin.lineage"),
		forge.WithSummary("Cross-plane propagation status, lag, and recent events for one entity"),
		forge.WithTags("Fabriq", "Admin"),
	}, c.ext.cfg.RouteOptions...)
	return r.GET(base+"/lineage/:entity/:id", c.handleLineage, opts...)
}

// handleLineage serves GET {BasePath}/lineage/:entity/:id.
func (c *adminController) handleLineage(ctx forge.Context) error {
	if err := c.requireCap(ctx, "lineage.read"); err != nil {
		return err
	}
	entityName := ctx.Param("entity")
	id := ctx.Param("id")
	if entityName == "" || id == "" {
		return forge.BadRequest("path params 'entity' and 'id' are required")
	}

	reg, err := c.ext.resolveRegistry()
	if err != nil {
		return forge.InternalError(err)
	}
	ent, ok := reg.Get(entityName)
	if !ok {
		return forge.BadRequest("unknown entity type: " + entityName)
	}

	fab, err := c.ext.resolveFabric()
	if err != nil {
		return forge.InternalError(err)
	}

	reqCtx := ctx.Request().Context()
	tid, terr := tenant.FromContext(reqCtx)
	if terr != nil {
		return forge.BadRequest("tenant is required")
	}

	row, found, fetchErr := fetchEntityRow(reqCtx, fab.Relational(), ent, id)
	if fetchErr != nil {
		return renderError(ctx, fetchErr)
	}
	if !found {
		return forge.NotFound("entity not found")
	}

	now := time.Now().UTC()
	truthVersion := asInt64(row["version"])
	updatedAt := asTimeString(row["updated_at"])
	if updatedAt == "" {
		updatedAt = asTimeString(row["updatedAt"])
	}

	outboxStage, events := c.inspectOutboxLineage(reqCtx, fab.Relational(), entityName, id, truthVersion, now)
	graphStage := c.inspectProjectionLineage(reqCtx, tid, "graph", entityHasGraph(ent.Spec), entityName, id, truthVersion)
	searchStage := c.inspectProjectionLineage(reqCtx, tid, "search", ent.Spec.Search.Index != "", entityName, id, truthVersion)
	vectorStage := inspectVectorLineage(reqCtx, fab.Vector(), ent.Spec.Embed != nil, entityName, id, truthVersion)
	distillStage := inspectDistillLineage(reqCtx, reg, fab.Relational(), entityName, id, truthVersion)

	stages := []lineageStage{
		{
			Plane:     "relational",
			Status:    "synced",
			Version:   truthVersion,
			UpdatedAt: updatedAt,
		},
		outboxStage,
		graphStage,
		searchStage,
		vectorStage,
		distillStage,
	}

	overall, maxLag := summarizeLineage(stages)
	return ctx.JSON(http.StatusOK, lineageResponse{
		Entity:        entityName,
		ID:            id,
		TruthVersion:  truthVersion,
		OverallStatus: overall,
		MaxVersionLag: maxLag,
		CheckedAt:     now.Format(time.RFC3339Nano),
		Stages:        stages,
		Events:        events,
	})
}

func (c *adminController) inspectOutboxLineage(reqCtx context.Context, rel query.RelationalQuerier, entityName, id string, truthVersion int64, now time.Time) (lineageStage, []lineageEvent) {
	stage := lineageStage{Plane: "outbox"}
	events := []lineageEvent{}

	sql := `SELECT id, version, type, at::text AS at,
			(published_at IS NOT NULL) AS published,
			COALESCE(published_at::text, '') AS published_at,
			COALESCE(stream_id, '') AS stream_id
		FROM fabriq_outbox
		WHERE tenant_id = current_setting('app.tenant_id', true)
		  AND aggregate = $1
		  AND agg_id = $2
		ORDER BY id DESC
		LIMIT ` + strconv.Itoa(maxLineageEvents)

	var rows []lineageOutboxRow
	if qErr := rel.Query(reqCtx, &rows, sql, entityName, id); qErr != nil {
		if errors.Is(qErr, fabriqerr.ErrRawSQLUnsupported) {
			stage.Status = "unavailable"
			stage.Message = "outbox history requires a SQL-backed relational store"
			return stage, events
		}
		stage.Status = "error"
		stage.Message = fabriqerr.SafeMessage(fabriqerr.CodeInternal)
		return stage, events
	}

	var latestPublishedVersion int64
	var latestAt string
	for _, r := range rows {
		ev := lineageEvent{
			ID:          r.ID,
			Version:     r.Version,
			Type:        r.Type,
			At:          r.At,
			Published:   r.Published,
			PublishedAt: r.PublishedAt,
			StreamID:    r.StreamID,
			RelayLagMS:  computeRelayLagMS(r.At, r.PublishedAt, r.Published, now),
		}
		events = append(events, ev)
		if r.Published && r.Version > latestPublishedVersion {
			latestPublishedVersion = r.Version
		}
		if latestAt == "" {
			latestAt = r.At
		}
	}

	stage.Version = latestPublishedVersion
	stage.UpdatedAt = latestAt
	stage.Detail = map[string]any{"eventCount": len(events)}
	if len(events) == 0 {
		if truthVersion > 0 {
			stage.Status = "pending"
			stage.VersionLag = truthVersion
			return stage, events
		}
		stage.Status = "synced"
		return stage, events
	}
	stage.EventVersion = events[0].ID
	stage.LagMS = events[0].RelayLagMS
	if truthVersion > latestPublishedVersion {
		stage.VersionLag = truthVersion - latestPublishedVersion
	}
	switch {
	case stage.VersionLag == 0 && events[0].Published:
		stage.Status = "synced"
	case latestPublishedVersion == 0:
		stage.Status = "pending"
	default:
		stage.Status = "lagging"
	}
	return stage, events
}

func (c *adminController) inspectProjectionLineage(reqCtx context.Context, tid, proj string, applicable bool, entityName, id string, truthVersion int64) lineageStage {
	stage := lineageStage{Plane: proj}
	if !applicable {
		stage.Status = "not_applicable"
		return stage
	}
	sr := c.ext.resolveStateRepo()
	if sr == nil {
		stage.Status = "unavailable"
		stage.Message = "projection bookkeeping unavailable"
		return stage
	}
	applied, aErr := sr.AppliedVersion(reqCtx, tid, proj, entityName, id)
	if aErr != nil {
		stage.Status = "error"
		stage.Message = fabriqerr.SafeMessage(fabriqerr.CodeInternal)
		return stage
	}
	st, sErr := sr.Get(reqCtx, tid, proj)
	if sErr != nil {
		stage.Status = "error"
		stage.Message = fabriqerr.SafeMessage(fabriqerr.CodeInternal)
		return stage
	}
	stage.Version = applied
	stage.TargetName = st.TargetName
	stage.EventVersion = st.EventVersion
	if st.Status != "" {
		stage.Detail = map[string]any{"projectionStatus": st.Status, "modelVersion": st.ModelVersion}
	}
	if truthVersion > applied {
		stage.VersionLag = truthVersion - applied
	}
	switch {
	case stage.VersionLag == 0:
		stage.Status = "synced"
	case applied == 0:
		stage.Status = "pending"
	default:
		stage.Status = "lagging"
	}
	return stage
}

func inspectVectorLineage(reqCtx context.Context, vq query.VectorQuerier, applicable bool, entityName, id string, truthVersion int64) lineageStage {
	stage := lineageStage{Plane: "vector"}
	if !applicable {
		stage.Status = "not_applicable"
		return stage
	}
	vec, err := vq.Get(reqCtx, entityName, id)
	if err != nil {
		switch {
		case errors.Is(err, fabriqerr.ErrStoreNotConfigured):
			stage.Status = "unavailable"
			stage.Message = "vector store not configured"
		case errors.Is(err, fabriqerr.ErrNotFound):
			stage.Status = "pending"
			stage.VersionLag = truthVersion
		default:
			stage.Status = "error"
			stage.Message = fabriqerr.SafeMessage(fabriqerr.CodeInternal)
		}
		return stage
	}
	stage.Status = "synced"
	stage.Detail = map[string]any{"dims": len(vec)}
	return stage
}

func inspectDistillLineage(reqCtx context.Context, reg *registry.Registry, rel query.RelationalQuerier, entityName, id string, truthVersion int64) lineageStage {
	stage := lineageStage{Plane: "distill"}
	digestEnt, ok := reg.Get(agent.DigestEntity)
	if !ok {
		stage.Status = "not_applicable"
		return stage
	}
	row, found, err := fetchEntityRow(reqCtx, rel, digestEnt, agent.L0ID(entityName, id))
	if err != nil {
		stage.Status = "error"
		stage.Message = fabriqerr.SafeMessage(fabriqerr.CodeInternal)
		return stage
	}
	if !found {
		stage.Status = "pending"
		stage.VersionLag = truthVersion
		return stage
	}
	digestVer := asInt64(row["source_version"])
	if digestVer == 0 {
		digestVer = asInt64(row["sourceVersion"])
	}
	if digestVer == 0 {
		digestVer = asInt64(row["version"])
	}
	stage.Version = digestVer
	stage.Status = "synced"
	if digestVer > 0 && truthVersion > digestVer {
		stage.VersionLag = truthVersion - digestVer
		stage.Status = "lagging"
	}
	detail := map[string]any{}
	if ch, ok := row["content_hash"].(string); ok && ch != "" {
		detail["contentHash"] = ch
	} else if ch, ok := row["contentHash"].(string); ok && ch != "" {
		detail["contentHash"] = ch
	}
	if sh, ok := row["sem_hash"].(string); ok && sh != "" {
		detail["semHash"] = sh
	} else if sh, ok := row["semHash"].(string); ok && sh != "" {
		detail["semHash"] = sh
	}
	if len(detail) > 0 {
		stage.Detail = detail
	}
	return stage
}

func entityHasGraph(spec registry.EntitySpec) bool {
	return spec.GraphNode != "" || spec.GraphEdge != nil || len(spec.Edges) > 0
}

func fetchEntityRow(reqCtx context.Context, rel query.RelationalQuerier, ent *registry.Entity, id string) (row map[string]any, found bool, err error) {
	if ent.Binding.IsDynamic() {
		var rows []map[string]any
		if listErr := rel.List(reqCtx, ent.Spec.Name, query.ListQuery{
			Where: query.Where{query.Eq("id", id)},
			Limit: 1,
		}, &rows); listErr != nil {
			return nil, false, listErr
		}
		if len(rows) == 0 {
			return nil, false, nil
		}
		return rows[0], true, nil
	}
	modelPtr := reflect.New(ent.Binding.ModelType())
	if getErr := rel.Get(reqCtx, ent.Spec.Name, id, modelPtr.Interface()); getErr != nil {
		if errors.Is(getErr, fabriqerr.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, getErr
	}
	vals, valErr := ent.Binding.ValuesByColumn(modelPtr.Elem().Interface())
	if valErr != nil {
		return nil, false, valErr
	}
	return vals, true, nil
}

func summarizeLineage(stages []lineageStage) (status string, maxLag int64) {
	hasError := false
	hasLag := false
	hasUnavailable := false
	for _, s := range stages {
		if s.VersionLag > maxLag {
			maxLag = s.VersionLag
		}
		switch s.Status {
		case "error":
			hasError = true
		case "lagging", "pending":
			hasLag = true
		case "unavailable":
			hasUnavailable = true
		}
	}
	switch {
	case hasError:
		return "error", maxLag
	case hasLag:
		return "lagging", maxLag
	case hasUnavailable:
		return "partial", maxLag
	default:
		return "synced", maxLag
	}
}

func computeRelayLagMS(atStr, publishedAtStr string, published bool, now time.Time) *int64 {
	at, ok := parseLineageTime(atStr)
	if !ok {
		return nil
	}
	end := now
	if published {
		pub, pubOK := parseLineageTime(publishedAtStr)
		if !pubOK {
			return nil
		}
		end = pub
	}
	ms := end.Sub(at).Milliseconds()
	if ms < 0 {
		ms = 0
	}
	return &ms
}

func parseLineageTime(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999-07",
		"2006-01-02 15:04:05-07",
		"2006-01-02 15:04:05.999999Z07:00",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case float64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	case string:
		i, _ := strconv.ParseInt(n, 10, 64)
		return i
	default:
		return 0
	}
}

func asTimeString(v any) string {
	switch t := v.(type) {
	case time.Time:
		if t.IsZero() {
			return ""
		}
		return t.UTC().Format(time.RFC3339Nano)
	case string:
		return t
	default:
		return ""
	}
}

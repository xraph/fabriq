package adminapi

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	"github.com/xraph/forge"

	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/reactor"
	"github.com/xraph/fabriq/core/tenant"
)

// ReactorService is the narrow runtime surface the reactor admin endpoints
// consume. *reactor.Manager satisfies it directly.
type ReactorService interface {
	List() []reactor.Status
	ListDLQ(ctx context.Context, name string, filter reactor.DLQFilter) ([]reactor.DLQEntry, error)
	CountDLQ(ctx context.Context, name, tenantID string, status reactor.DLQStatus) (int64, error)
	ReplayDLQ(ctx context.Context, name, tenantID, id string) (reactor.DLQEntry, error)
}

type reactorItem struct {
	reactor.Status
	DLQPending int64 `json:"dlqPending"`
}

type reactorsListResponse struct {
	Reactors []reactorItem `json:"reactors"`
}

type reactorDLQListResponse struct {
	Items      []reactor.DLQEntry `json:"items"`
	NextCursor string             `json:"nextCursor"`
}

type reactorDLQReplayResponse struct {
	Entry reactor.DLQEntry `json:"entry"`
}

func (c *adminController) registerReactorRoutes(r forge.Router) error {
	base := c.ext.cfg.BasePath
	routeOpts := c.ext.cfg.RouteOptions

	listOpts := append([]forge.RouteOption{
		forge.WithName("fabriq.admin.reactors.list"),
		forge.WithSummary("List durable reactors and pending DLQ counts"),
		forge.WithTags("Fabriq", "Admin"),
	}, routeOpts...)
	if err := r.GET(base+"/reactors", c.handleListReactors, listOpts...); err != nil {
		return err
	}

	dlqOpts := append([]forge.RouteOption{
		forge.WithName("fabriq.admin.reactors.dlq.list"),
		forge.WithSummary("List dead-letter entries for a reactor"),
		forge.WithTags("Fabriq", "Admin"),
	}, routeOpts...)
	if err := r.GET(base+"/reactors/:name/dlq", c.handleListReactorDLQ, dlqOpts...); err != nil {
		return err
	}

	replayOpts := append([]forge.RouteOption{
		forge.WithName("fabriq.admin.reactors.dlq.replay"),
		forge.WithSummary("Replay a parked dead-letter entry for a reactor"),
		forge.WithTags("Fabriq", "Admin"),
	}, routeOpts...)
	return r.POST(base+"/reactors/:name/dlq/:id/replay", c.handleReplayReactorDLQ, replayOpts...)
}

func (c *adminController) handleListReactors(ctx forge.Context) error {
	if err := c.requireCap(ctx, "reactors.read"); err != nil {
		return err
	}
	svc := c.ext.resolveReactors()
	if svc == nil {
		return ctx.JSON(http.StatusNotImplemented, map[string]string{
			"error": "reactors not configured",
		})
	}
	reqCtx := ctx.Request().Context()
	tid, terr := tenant.FromContext(reqCtx)
	if terr != nil {
		return forge.BadRequest("tenant is required")
	}

	statuses := svc.List()
	items := make([]reactorItem, 0, len(statuses))
	for _, st := range statuses {
		pending, cerr := svc.CountDLQ(reqCtx, st.Name, tid, reactor.DLQStatusPending)
		if cerr != nil {
			return renderError(ctx, cerr)
		}
		items = append(items, reactorItem{Status: st, DLQPending: pending})
	}
	return ctx.JSON(http.StatusOK, reactorsListResponse{Reactors: items})
}

func (c *adminController) handleListReactorDLQ(ctx forge.Context) error {
	if err := c.requireCap(ctx, "reactors.read"); err != nil {
		return err
	}
	svc := c.ext.resolveReactors()
	if svc == nil {
		return ctx.JSON(http.StatusNotImplemented, map[string]string{
			"error": "reactors not configured",
		})
	}
	reqCtx := ctx.Request().Context()
	tid, terr := tenant.FromContext(reqCtx)
	if terr != nil {
		return forge.BadRequest("tenant is required")
	}

	name := strings.TrimSpace(ctx.Param("name"))
	if name == "" {
		return forge.BadRequest("path param 'name' is required")
	}

	limit := reactor.DefaultDLQLimit
	if lStr := ctx.Query("limit"); lStr != "" {
		parsed, perr := strconv.Atoi(lStr)
		if perr != nil || parsed < 1 {
			return forge.BadRequest("query param 'limit' must be a positive integer")
		}
		if parsed > reactor.MaxDLQLimit {
			parsed = reactor.MaxDLQLimit
		}
		limit = parsed
	}

	var status reactor.DLQStatus
	if rawStatus := strings.TrimSpace(ctx.Query("status")); rawStatus != "" {
		status = reactor.DLQStatus(rawStatus)
		if !reactor.ValidDLQStatus(status) {
			return forge.BadRequest("query param 'status' must be pending, replayed, or resolved")
		}
	}

	fetchLimit := limit + 1
	if fetchLimit > reactor.MaxDLQLimit {
		fetchLimit = reactor.MaxDLQLimit
	}
	entries, err := svc.ListDLQ(reqCtx, name, reactor.DLQFilter{
		Reactor:  name,
		TenantID: tid,
		Status:   status,
		Limit:    fetchLimit,
		Cursor:   strings.TrimSpace(ctx.Query("cursor")),
	})
	if err != nil {
		return renderError(ctx, err)
	}

	nextCursor := ""
	if len(entries) > limit {
		entries = entries[:limit]
		nextCursor = entries[len(entries)-1].ID
	} else if limit == reactor.MaxDLQLimit && len(entries) == limit {
		more, merr := svc.ListDLQ(reqCtx, name, reactor.DLQFilter{
			Reactor:  name,
			TenantID: tid,
			Status:   status,
			Limit:    1,
			Cursor:   entries[len(entries)-1].ID,
		})
		if merr != nil {
			return renderError(ctx, merr)
		}
		if len(more) > 0 {
			nextCursor = entries[len(entries)-1].ID
		}
	}
	return ctx.JSON(http.StatusOK, reactorDLQListResponse{
		Items:      entries,
		NextCursor: nextCursor,
	})
}

func (c *adminController) handleReplayReactorDLQ(ctx forge.Context) error {
	if err := c.requireCap(ctx, "reactors.admin"); err != nil {
		return err
	}
	svc := c.ext.resolveReactors()
	if svc == nil {
		return ctx.JSON(http.StatusNotImplemented, map[string]string{
			"error": "reactors not configured",
		})
	}
	reqCtx := ctx.Request().Context()
	tid, terr := tenant.FromContext(reqCtx)
	if terr != nil {
		return forge.BadRequest("tenant is required")
	}

	name := strings.TrimSpace(ctx.Param("name"))
	id := strings.TrimSpace(ctx.Param("id"))
	if name == "" || id == "" {
		return renderError(ctx, fabriqerr.New(fabriqerr.CodeInvalidInput, "reactor name and DLQ entry id are required"))
	}

	entry, err := svc.ReplayDLQ(reqCtx, name, tid, id)
	if err != nil {
		return renderError(ctx, err)
	}
	return ctx.JSON(http.StatusOK, reactorDLQReplayResponse{Entry: entry})
}

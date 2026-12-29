// Package policy defines engine-neutral row-level authorization policies and a
// query.Fabric decorator that enforces them across writes and capability ports.
package policy

import (
	"context"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
)

// EntityWildcard is passed to RowPolicy.AuthorizeRead for operations that
// cannot be attributed to a single entity (for example, raw SQL queries), and
// to RowPolicy.AuthorizeWrite for bulk projection mutations. Only an
// unrestricted AllowAll / nil decision satisfies it.
const EntityWildcard = "*"

// Decision is the row-visibility verdict returned by RowPolicy.AuthorizeRead.
//
// A zero Decision fails closed (IsDeny reports true). DenyAll takes precedence
// over every other field. When both Filter and AllowedIDs are populated,
// EffectiveFilter intersects (ANDs) them.
type Decision struct {
	AllowAll   bool
	DenyAll    bool
	Filter     query.Where
	AllowedIDs []string
}

// IsDeny reports whether the decision denies all access. Zero-valued decisions
// and decisions with a non-nil empty AllowedIDs slice fail closed.
func (d Decision) IsDeny() bool {
	if d.DenyAll {
		return true
	}
	if d.AllowedIDs != nil && len(d.AllowedIDs) == 0 {
		return true
	}
	return !d.AllowAll && len(d.Filter) == 0 && len(d.AllowedIDs) == 0
}

// EffectiveFilter returns a freshly allocated query.Where combining Filter and
// AllowedIDs (when set) without mutating the receiver.
func (d Decision) EffectiveFilter() query.Where {
	n := len(d.Filter)
	if len(d.AllowedIDs) > 0 {
		n++
	}
	if n == 0 {
		return nil
	}
	out := make(query.Where, 0, n)
	out = append(out, d.Filter...)
	if len(d.AllowedIDs) > 0 {
		ids := make([]string, len(d.AllowedIDs))
		copy(ids, d.AllowedIDs)
		out = append(out, query.In(registry.ColumnID, ids))
	}
	return out
}

// RowPolicy resolves row-level read visibility and write authorization for a
// calling context. Implementations must fail closed on missing identity or
// authorization-store errors.
type RowPolicy interface {
	// AuthorizeRead returns the row-visibility Decision for entity.
	AuthorizeRead(ctx context.Context, entity string) (Decision, error)

	// AuthorizeWrite returns nil when cmd is permitted, or an error (typically
	// *fabriqerr.Error with fabriqerr.CodePermissionDenied) otherwise.
	AuthorizeWrite(ctx context.Context, cmd command.Command) error
}

// denyAllPolicy is the fail-closed fallback used when Wrap receives a nil RowPolicy.
type denyAllPolicy struct{}

func (denyAllPolicy) AuthorizeRead(_ context.Context, _ string) (Decision, error) {
	return Decision{DenyAll: true}, nil
}

func (denyAllPolicy) AuthorizeWrite(_ context.Context, cmd command.Command) error {
	return permissionDenied(cmd.Entity, cmd.AggID, "write denied: no policy configured")
}

func normalizePolicy(pol RowPolicy) RowPolicy {
	if pol == nil {
		return denyAllPolicy{}
	}
	return pol
}

func permissionDenied(entity, id, msg string) error {
	return fabriqerr.New(fabriqerr.CodePermissionDenied, msg, fabriqerr.WithEntity(entity, id))
}

func appendWhere(base, extra query.Where) query.Where {
	total := len(base) + len(extra)
	if total == 0 {
		return nil
	}
	out := make(query.Where, 0, total)
	out = append(out, base...)
	out = append(out, extra...)
	return out
}

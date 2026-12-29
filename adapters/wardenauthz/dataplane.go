package wardenauthz

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xraph/warden"
	"github.com/xraph/warden/assignment"
	wpolicy "github.com/xraph/warden/policy"
	"github.com/xraph/warden/role"
	"github.com/xraph/warden/store"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/policy"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

const (
	defaultReadAction   = "read"
	defaultReadRelation = "viewer"
	defaultAdminRole    = "tenant-admin"
	maxCNFClauses       = 32
)

// dataPlaneEngine is the subset of *warden.Engine used by DataPlane.
type dataPlaneEngine interface {
	Check(ctx context.Context, req *warden.CheckRequest, opts ...warden.CallOption) (*warden.CheckResult, error)
	Explain(ctx context.Context, req *warden.CheckRequest, opts ...warden.CallOption) (*warden.Explanation, error)
	SubjectRoles(ctx context.Context, kind warden.SubjectKind, subjectID string, opts ...warden.CallOption) (direct, all []*role.Role, err error)
	Store() store.Store
}

type attrFilter struct {
	subjectAttr string
	column      string
}

// DataPlane implements policy.RowPolicy over a *warden.Engine, compiling RBAC,
// ReBAC, ABAC/PBAC, and subject-attribute/scope rules into query.Where
// predicates with fail-closed semantics.
type DataPlane struct {
	eng          dataPlaneEngine
	reg          *registry.Registry
	rel          query.RelationalQuerier
	subject      SubjectFunc
	appID        string
	adminRoles   map[string]bool
	readAction   string
	readRelation string
	writeAction  func(command.Op) string
	columnMap    map[string]string
	attrFilters  []attrFilter
	scopeColumn  string
	now          func() time.Time
}

// DataPlaneOption configures a DataPlane.
type DataPlaneOption func(*DataPlane)

// WithDataPlaneSubjectFunc overrides subject extraction (defaults to DefaultSubject).
func WithDataPlaneSubjectFunc(f SubjectFunc) DataPlaneOption {
	return func(d *DataPlane) {
		if f != nil {
			d.subject = f
		}
	}
}

// WithRegistry supplies the entity registry used to validate compiled policy
// columns, detect optional scope_id columns, and extract write payload attrs.
func WithRegistry(reg *registry.Registry) DataPlaneOption {
	return func(d *DataPlane) { d.reg = reg }
}

// WithRelational supplies the relational port used on OpPatch and OpDelete to
// load existing row attributes before evaluating Warden ABAC write policies.
func WithRelational(rel query.RelationalQuerier) DataPlaneOption {
	return func(d *DataPlane) { d.rel = rel }
}

// WithAppID sets the Warden appID used when bridging tenant.FromContext into a
// Warden context scope.
func WithAppID(appID string) DataPlaneOption {
	return func(d *DataPlane) { d.appID = appID }
}

// WithAdminRoles replaces the role slugs eligible for the tenant-admin shortcut
// (default: "tenant-admin"). Passing no slugs disables the shortcut.
func WithAdminRoles(slugs ...string) DataPlaneOption {
	return func(d *DataPlane) {
		d.adminRoles = make(map[string]bool, len(slugs))
		for _, s := range slugs {
			if s != "" {
				d.adminRoles[s] = true
			}
		}
	}
}

// WithReadAction overrides the Warden action checked on reads (default "read").
func WithReadAction(action string) DataPlaneOption {
	return func(d *DataPlane) {
		if action != "" {
			d.readAction = action
		}
	}
}

// WithReadRelation overrides the ReBAC relation listed for instance-level read
// grants (default "viewer"). Pass "" to disable ReBAC tuple enumeration.
func WithReadRelation(rel string) DataPlaneOption {
	return func(d *DataPlane) { d.readRelation = rel }
}

// WithWriteActionFunc overrides how command.Op values map to Warden action names.
func WithWriteActionFunc(fn func(command.Op) string) DataPlaneOption {
	return func(d *DataPlane) {
		if fn != nil {
			d.writeAction = fn
		}
	}
}

// WithColumnMap maps Warden resource attribute names to entity column names.
func WithColumnMap(m map[string]string) DataPlaneOption {
	return func(d *DataPlane) {
		if len(m) == 0 {
			return
		}
		d.columnMap = make(map[string]string, len(m))
		for k, v := range m {
			d.columnMap[k] = v
		}
	}
}

// WithAttributeFilter requires rows to match the calling subject's attribute
// value (scalar or slice) on column. Missing or empty subject attributes fail
// closed. On non-delete writes with a payload, column must also match.
func WithAttributeFilter(subjectAttr, column string) DataPlaneOption {
	return func(d *DataPlane) {
		if subjectAttr != "" && column != "" {
			d.attrFilters = append(d.attrFilters, attrFilter{subjectAttr: subjectAttr, column: column})
		}
	}
}

// WithScopeColumn sets the secondary scope column enforced when
// tenant.ScopeFromContext is set (default registry.ColumnScope). Pass "" to
// disable automatic scope-column filtering.
func WithScopeColumn(column string) DataPlaneOption {
	return func(d *DataPlane) { d.scopeColumn = column }
}

// WithClock overrides the clock used for PBAC NotBefore/NotAfter evaluation.
func WithClock(now func() time.Time) DataPlaneOption {
	return func(d *DataPlane) {
		if now != nil {
			d.now = now
		}
	}
}

// NewDataPlane constructs a DataPlane over eng. eng must be non-nil.
func NewDataPlane(eng *warden.Engine, opts ...DataPlaneOption) *DataPlane {
	if eng == nil {
		panic("wardenauthz: NewDataPlane requires a non-nil *warden.Engine")
	}
	d := &DataPlane{
		eng:          eng,
		subject:      DefaultSubject,
		adminRoles:   map[string]bool{defaultAdminRole: true},
		readAction:   defaultReadAction,
		readRelation: defaultReadRelation,
		writeAction:  defaultWriteAction,
		scopeColumn:  registry.ColumnScope,
		now:          time.Now,
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

var _ policy.RowPolicy = (*DataPlane)(nil)

func defaultWriteAction(op command.Op) string {
	switch op {
	case command.OpCreate:
		return "create"
	case command.OpUpdate, command.OpPatch:
		return "update"
	case command.OpDelete:
		return "delete"
	case command.OpUpsert:
		return "upsert"
	default:
		return op.Verb()
	}
}

// AuthorizeRead compiles a row-visibility policy.Decision for entity.
// Any missing tenant, tenant mismatch, missing subject ID, store error, or
// uncompilable deny policy fails closed.
func (d *DataPlane) AuthorizeRead(ctx context.Context, entity string) (policy.Decision, error) {
	wCtx, tenantID, err := d.wardenContext(ctx)
	if err != nil {
		return policy.Decision{DenyAll: true}, err
	}
	subj := d.subject(ctx)
	if subj.ID == "" {
		return policy.Decision{DenyAll: true}, nil
	}
	roleSlugs, err := d.subjectRoleSlugs(wCtx, subj)
	if err != nil {
		return policy.Decision{DenyAll: true}, err
	}
	if d.isAdmin(roleSlugs) {
		return policy.Decision{AllowAll: true}, nil
	}
	if entity == "" || entity == policy.EntityWildcard {
		return policy.Decision{DenyAll: true}, nil
	}

	req := &warden.CheckRequest{
		Subject:  subj,
		Action:   warden.Action{Name: d.readAction},
		Resource: warden.Resource{Type: entity},
	}
	expl, err := d.eng.Explain(wCtx, req)
	if err != nil {
		return policy.Decision{DenyAll: true}, err
	}
	if expl.Err != "" {
		return policy.Decision{DenyAll: true}, fmt.Errorf("wardenauthz: explain failed: %s", expl.Err)
	}
	if expl.ABAC.State == warden.LaneDeny {
		return policy.Decision{DenyAll: true}, nil
	}

	unrestrictedAllow := expl.RBAC.State == warden.LaneAllow
	namespaces := warden.AncestorNamespaces(warden.NamespaceFromContext(wCtx))

	allowClauses, denyConds, unconditionalAllow, unconditionalDeny, err := d.compilePolicies(wCtx, tenantID, namespaces, subj, roleSlugs, entity)
	if err != nil {
		return policy.Decision{DenyAll: true}, err
	}
	if unconditionalDeny {
		return policy.Decision{DenyAll: true}, nil
	}
	if unconditionalAllow {
		unrestrictedAllow = true
	}

	var allowedIDs []string
	if !unrestrictedAllow {
		allowedIDs, err = d.collectAllowedIDs(wCtx, tenantID, namespaces, subj, entity)
		if err != nil {
			return policy.Decision{DenyAll: true}, err
		}
	}

	extraWhere, ok := d.subjectAndScopeFilters(ctx, entity, subj)
	if !ok {
		return policy.Decision{DenyAll: true}, nil
	}
	extraWhere = append(extraWhere, denyConds...)

	if unrestrictedAllow {
		if len(extraWhere) == 0 {
			return policy.Decision{AllowAll: true}, nil
		}
		return policy.Decision{Filter: extraWhere}, nil
	}

	allowWhere, pureIDs, allowed := combineAllowClauses(allowClauses, allowedIDs)
	if !allowed {
		return policy.Decision{DenyAll: true}, nil
	}
	if len(extraWhere) == 0 {
		if len(pureIDs) > 0 {
			return policy.Decision{AllowedIDs: pureIDs}, nil
		}
		return policy.Decision{Filter: allowWhere}, nil
	}
	var filter query.Where
	if len(allowWhere) > 0 {
		filter = append(filter, allowWhere...)
	}
	if len(pureIDs) > 0 {
		filter = append(filter, query.In(registry.ColumnID, pureIDs))
	}
	filter = append(filter, extraWhere...)
	return policy.Decision{Filter: filter}, nil
}

// AuthorizeWrite verifies whether the calling subject may execute cmd.
// Any missing tenant, tenant mismatch, missing subject ID, attribute-filter
// mismatch, denial, or engine error fails closed.
func (d *DataPlane) AuthorizeWrite(ctx context.Context, cmd command.Command) error {
	wCtx, _, err := d.wardenContext(ctx)
	if err != nil {
		return err
	}
	subj := d.subject(ctx)
	if subj.ID == "" {
		return fabriqerr.New(fabriqerr.CodePermissionDenied, "missing subject identity", fabriqerr.WithEntity(cmd.Entity, cmd.AggID))
	}
	roleSlugs, err := d.subjectRoleSlugs(wCtx, subj)
	if err != nil {
		return err
	}
	if d.isAdmin(roleSlugs) {
		return nil
	}
	if cmd.Entity == "" || cmd.Entity == policy.EntityWildcard {
		return fabriqerr.New(fabriqerr.CodePermissionDenied, "wildcard write denied", fabriqerr.WithEntity(cmd.Entity, cmd.AggID))
	}

	action := d.writeAction(cmd.Op)
	if !d.subjectHasAttrFilters(subj) {
		return fabriqerr.New(fabriqerr.CodePermissionDenied, "missing required subject attribute", fabriqerr.WithEntity(cmd.Entity, cmd.AggID), fabriqerr.WithOp(action))
	}
	attrs, aerr := d.writeAttrs(ctx, cmd)
	if aerr != nil {
		return aerr
	}
	if d.scopeColumn != "" && d.entityHasColumn(cmd.Entity, d.scopeColumn) {
		if sc, ok := tenant.ScopeFromContext(ctx); ok {
			if cmd.Op == command.OpPatch {
				if rawCur, patched := d.patchColumnValue(cmd.Patch, d.scopeColumn); patched && rawCur != nil && rawCur != "" && fmt.Sprint(rawCur) != sc {
					return fabriqerr.New(fabriqerr.CodePermissionDenied, "write patch violates tenant scope", fabriqerr.WithEntity(cmd.Entity, cmd.AggID), fabriqerr.WithOp(action))
				}
			} else if cmd.Op != command.OpDelete {
				if cur, exists := attrs[d.scopeColumn]; exists && cur != nil && cur != "" && fmt.Sprint(cur) != sc {
					return fabriqerr.New(fabriqerr.CodePermissionDenied, "write payload violates tenant scope", fabriqerr.WithEntity(cmd.Entity, cmd.AggID), fabriqerr.WithOp(action))
				}
			}
		}
	}
	if len(d.attrFilters) > 0 {
		switch cmd.Op {
		case command.OpDelete:
		case command.OpPatch:
			if !d.patchMatchesAttrFilters(subj, cmd.Patch) {
				return fabriqerr.New(fabriqerr.CodePermissionDenied, "write patch violates attribute scope", fabriqerr.WithEntity(cmd.Entity, cmd.AggID), fabriqerr.WithOp(action))
			}
		default:
			if cmd.Payload == nil || !d.payloadMatchesAttrFilters(subj, attrs) {
				return fabriqerr.New(fabriqerr.CodePermissionDenied, "write payload violates attribute scope", fabriqerr.WithEntity(cmd.Entity, cmd.AggID), fabriqerr.WithOp(action))
			}
		}
	}

	res, err := d.eng.Check(wCtx, &warden.CheckRequest{
		Subject:  subj,
		Action:   warden.Action{Name: action},
		Resource: warden.Resource{Type: cmd.Entity, ID: cmd.AggID, Attributes: attrs},
	})
	if err != nil {
		return err
	}
	if !res.Allowed {
		return fabriqerr.New(fabriqerr.CodePermissionDenied, fmt.Sprintf("access denied: %s", res.Decision), fabriqerr.WithEntity(cmd.Entity, cmd.AggID), fabriqerr.WithOp(action))
	}
	return nil
}

func (d *DataPlane) wardenContext(ctx context.Context) (context.Context, string, error) {
	_, wTenant := warden.ScopeFromContext(ctx)
	fTenant, fErr := tenant.FromContext(ctx)
	if wTenant != "" {
		if fErr == nil && fTenant != "" && fTenant != wTenant {
			return nil, "", fmt.Errorf("wardenauthz: tenant mismatch (fabriq=%q, warden=%q)", fTenant, wTenant)
		}
		return ctx, wTenant, nil
	}
	if fErr == nil && fTenant != "" {
		return warden.WithTenant(ctx, d.appID, fTenant), fTenant, nil
	}
	return nil, "", tenant.ErrNoTenant
}

func (d *DataPlane) subjectRoleSlugs(ctx context.Context, subj warden.Subject) ([]string, error) {
	_, all, err := d.eng.SubjectRoles(ctx, subj.Kind, subj.ID)
	if err != nil {
		return nil, err
	}
	slugs := make([]string, 0, len(all))
	for _, r := range all {
		if r != nil && r.Slug != "" {
			slugs = append(slugs, r.Slug)
		}
	}
	return slugs, nil
}

func (d *DataPlane) isAdmin(roleSlugs []string) bool {
	if len(d.adminRoles) == 0 {
		return false
	}
	for _, slug := range roleSlugs {
		if d.adminRoles[slug] {
			return true
		}
	}
	return false
}

func (d *DataPlane) compilePolicies(ctx context.Context, tenantID string, namespaces []string, subj warden.Subject, roleSlugs []string, entity string) (allowClauses []query.Where, denyConds query.Where, unrestrictedAllow, unconditionalDeny bool, err error) {
	policies, err := d.eng.Store().ListActivePolicies(ctx, tenantID, namespaces)
	if err != nil {
		return nil, nil, false, false, err
	}
	now := d.now()
	if now.IsZero() {
		now = time.Now()
	}
	req := &warden.CheckRequest{
		Subject:  subj,
		Action:   warden.Action{Name: d.readAction},
		Resource: warden.Resource{Type: entity},
	}

	for _, pol := range policies {
		if !pol.EffectiveAt(now) {
			continue
		}
		if !warden.PolicySelectsSubject(pol, subj.Kind, subj.ID, roleSlugs) {
			continue
		}
		if !policyMatchesAction(pol.Actions, d.readAction) {
			continue
		}
		allType, specificIDs := matchPolicyResource(pol.Resources, entity)
		if !allType && len(specificIDs) == 0 {
			continue
		}

		resConds, nonResConds := splitConditions(pol.Conditions)
		nonResOK, evalErr := evalNonResourceConditions(nonResConds, req)
		if evalErr != nil {
			if pol.Effect != wpolicy.EffectAllow {
				return nil, nil, false, true, nil // fail closed on broken deny condition
			}
			continue
		}
		if !nonResOK {
			continue
		}

		if pol.Effect != wpolicy.EffectAllow {
			if len(resConds) == 0 {
				if allType {
					return nil, nil, false, true, nil
				}
				denyConds = append(denyConds, idNotMatchCond(specificIDs))
				continue
			}
			negated, ok := d.negateDenyConditions(entity, resConds)
			if !ok {
				return nil, nil, false, true, nil
			}
			if len(negated) == 0 {
				// Empty IN in deny never matches; skip.
				continue
			}
			if !allType {
				negated = append([]query.Cond{idNotMatchCond(specificIDs)}, negated...)
			}
			if len(negated) == 1 {
				denyConds = append(denyConds, negated[0])
			} else {
				denyConds = append(denyConds, query.Or(negated...))
			}
			continue
		}

		if len(resConds) == 0 {
			if allType {
				unrestrictedAllow = true
			} else {
				allowClauses = append(allowClauses, query.Where{idMatchCond(specificIDs)})
			}
			continue
		}
		compiled, ok := d.compileAllowConditions(entity, resConds)
		if !ok {
			continue
		}
		if !allType {
			compiled = append(compiled, idMatchCond(specificIDs))
		}
		if len(compiled) > 0 {
			allowClauses = append(allowClauses, compiled)
		}
	}
	return allowClauses, denyConds, unrestrictedAllow, false, nil
}

func (d *DataPlane) collectAllowedIDs(ctx context.Context, tenantID string, namespaces []string, subj warden.Subject, entity string) ([]string, error) {
	seen := map[string]struct{}{}
	if d.readRelation != "" {
		for _, ns := range namespaces {
			tuples, err := d.eng.Store().ListRelationObjects(ctx, tenantID, ns, string(subj.Kind), subj.ID, d.readRelation, 0)
			if err != nil {
				return nil, err
			}
			for _, tup := range tuples {
				if tup != nil && tup.ObjectType == entity && tup.ObjectID != "" {
					seen[tup.ObjectID] = struct{}{}
				}
			}
		}
	}

	assigns, err := d.eng.Store().ListAssignments(ctx, &assignment.ListFilter{
		TenantID:     tenantID,
		SubjectKind:  string(subj.Kind),
		SubjectID:    subj.ID,
		ResourceType: entity,
	})
	if err != nil {
		return nil, err
	}
	nsSet := make(map[string]bool, len(namespaces))
	for _, ns := range namespaces {
		nsSet[ns] = true
	}
	now := d.now()
	if now.IsZero() {
		now = time.Now()
	}
	for _, a := range assigns {
		if a == nil || a.ResourceID == "" || !nsSet[a.NamespacePath] {
			continue
		}
		if a.ExpiresAt != nil && !now.Before(*a.ExpiresAt) {
			continue
		}
		expl, eerr := d.eng.Explain(ctx, &warden.CheckRequest{
			Subject:  subj,
			Action:   warden.Action{Name: d.readAction},
			Resource: warden.Resource{Type: entity, ID: a.ResourceID},
		})
		if eerr != nil {
			return nil, eerr
		}
		if expl.Err != "" {
			return nil, fmt.Errorf("wardenauthz: explain resource assignment failed: %s", expl.Err)
		}
		if expl.RBAC.State == warden.LaneAllow {
			seen[a.ResourceID] = struct{}{}
		}
	}

	if len(seen) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(seen))
	for idVal := range seen {
		out = append(out, idVal)
	}
	sort.Strings(out)
	return out, nil
}

func lookupSubjectAttr(subj warden.Subject, key string) (val any, list []any, isList, ok bool) {
	v, exists := subj.Attributes[key]
	if !exists || v == nil {
		return nil, nil, false, false
	}
	items, sliceOK := sliceValues(v)
	if sliceOK {
		if len(items) == 0 {
			return nil, nil, true, false
		}
		return v, items, true, true
	}
	return v, nil, false, true
}

func (d *DataPlane) subjectHasAttrFilters(subj warden.Subject) bool {
	for _, af := range d.attrFilters {
		if _, _, _, ok := lookupSubjectAttr(subj, af.subjectAttr); !ok {
			return false
		}
	}
	return true
}

func (d *DataPlane) subjectAndScopeFilters(ctx context.Context, entity string, subj warden.Subject) (query.Where, bool) {
	var out query.Where
	for _, af := range d.attrFilters {
		val, _, _, ok := lookupSubjectAttr(subj, af.subjectAttr)
		if !ok {
			return nil, false
		}
		cond, ok := attributeFilterCond(af.column, val)
		if !ok {
			return nil, false
		}
		out = append(out, cond)
	}
	if d.scopeColumn != "" && d.entityHasColumn(entity, d.scopeColumn) {
		if sc, ok := tenant.ScopeFromContext(ctx); ok {
			out = append(out, query.Or(query.Eq(d.scopeColumn, sc), query.IsNull(d.scopeColumn)))
		}
	}
	return out, true
}

func valueMatchesAttr(want, actual any) bool {
	if actual == nil {
		return false
	}
	if items, isList := sliceValues(want); isList {
		for _, item := range items {
			if fmt.Sprint(item) == fmt.Sprint(actual) {
				return true
			}
		}
		return false
	}
	return fmt.Sprint(want) == fmt.Sprint(actual)
}

func (d *DataPlane) payloadMatchesAttrFilters(subj warden.Subject, attrs map[string]any) bool {
	for _, af := range d.attrFilters {
		want, _, _, ok := lookupSubjectAttr(subj, af.subjectAttr)
		if !ok {
			return false
		}
		actual, ok := attrs[af.column]
		if !ok || !valueMatchesAttr(want, actual) {
			return false
		}
	}
	return true
}

func (d *DataPlane) patchColumnValue(patch map[string]any, col string) (any, bool) {
	if len(patch) == 0 {
		return nil, false
	}
	if v, ok := patch[col]; ok {
		return v, true
	}
	for k, mapped := range d.columnMap {
		if mapped == col {
			if v, ok := patch[k]; ok {
				return v, true
			}
		}
	}
	return nil, false
}

func (d *DataPlane) patchMatchesAttrFilters(subj warden.Subject, patch map[string]any) bool {
	for _, af := range d.attrFilters {
		want, ok := subj.Attributes[af.subjectAttr]
		if !ok || want == nil {
			return false
		}
		if items, isList := sliceValues(want); isList && len(items) == 0 {
			return false
		}
		if actual, patched := d.patchColumnValue(patch, af.column); patched && !valueMatchesAttr(want, actual) {
			return false
		}
	}
	return true
}

func (d *DataPlane) loadExistingAttrs(ctx context.Context, entity, aggID string) (map[string]any, error) {
	if d.rel == nil || d.reg == nil || aggID == "" {
		return nil, nil
	}
	ent, ok := d.reg.Get(entity)
	if !ok {
		return nil, nil
	}
	lookupCtx := tenant.WithoutScope(ctx)
	if ent.Binding.IsDynamic() {
		var rows []map[string]any
		if gerr := d.rel.GetMany(lookupCtx, entity, []string{aggID}, &rows); gerr != nil {
			return nil, gerr
		}
		if len(rows) == 0 {
			return nil, nil
		}
		cp := make(map[string]any, len(rows[0]))
		for k, v := range rows[0] {
			cp[k] = v
		}
		return cp, nil
	}
	model := ent.Binding.NewModel()
	gerr := d.rel.Get(lookupCtx, entity, aggID, model)
	if errors.Is(gerr, fabriqerr.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	return ent.Binding.ValuesByColumn(model)
}

func (d *DataPlane) writeAttrs(ctx context.Context, cmd command.Command) (map[string]any, error) {
	if cmd.Op == command.OpPatch || cmd.Op == command.OpDelete {
		attrs, err := d.loadExistingAttrs(ctx, cmd.Entity, cmd.AggID)
		if err != nil {
			return nil, err
		}
		if cmd.Op == command.OpPatch && len(cmd.Patch) > 0 {
			if attrs == nil {
				attrs = make(map[string]any, len(cmd.Patch))
			}
			for k, v := range cmd.Patch {
				col := k
				if mapped, found := d.columnMap[k]; found {
					col = mapped
				}
				attrs[col] = v
			}
		}
		if d.scopeColumn != "" && d.entityHasColumn(cmd.Entity, d.scopeColumn) {
			if sc, ok := tenant.ScopeFromContext(ctx); ok {
				if attrs == nil {
					attrs = map[string]any{}
				}
				if cur, exists := attrs[d.scopeColumn]; !exists || cur == nil || cur == "" {
					attrs[d.scopeColumn] = sc
				}
			}
		}
		return attrs, nil
	}
	return d.payloadAttrs(ctx, cmd.Entity, cmd.Payload), nil
}

func (d *DataPlane) payloadAttrs(ctx context.Context, entity string, payload any) map[string]any {
	var attrs map[string]any
	switch p := payload.(type) {
	case nil:
	case map[string]any:
		attrs = make(map[string]any, len(p))
		for k, v := range p {
			attrs[k] = v
		}
	default:
		if d.reg != nil {
			if ent, ok := d.reg.Get(entity); ok {
				if vals, err := ent.Binding.ValuesByColumn(payload); err == nil {
					attrs = vals
				}
			}
		}
	}
	if d.scopeColumn != "" && d.entityHasColumn(entity, d.scopeColumn) {
		if sc, ok := tenant.ScopeFromContext(ctx); ok {
			if attrs == nil {
				attrs = map[string]any{}
			}
			if cur, exists := attrs[d.scopeColumn]; !exists || cur == nil || cur == "" {
				attrs[d.scopeColumn] = sc
			}
		}
	}
	return attrs
}

func (d *DataPlane) resolveResourceColumn(entity, field string) (string, bool) {
	rest, ok := strings.CutPrefix(field, "resource.")
	if !ok || rest == "" {
		return "", false
	}
	if rest == "id" {
		return registry.ColumnID, true
	}
	if attr, hasAttr := strings.CutPrefix(rest, "attributes."); hasAttr {
		rest = attr
	}
	if rest == "" || rest == "type" {
		return "", false
	}
	if mapped, found := d.columnMap[rest]; found {
		rest = mapped
	}
	if d.reg != nil {
		ent, exists := d.reg.Get(entity)
		if !exists || !ent.Binding.HasColumn(rest) {
			return "", false
		}
	}
	return rest, true
}

func (d *DataPlane) entityHasColumn(entity, col string) bool {
	if d.reg == nil {
		return false
	}
	ent, ok := d.reg.Get(entity)
	return ok && ent.Binding.HasColumn(col)
}

func (d *DataPlane) compileAllowConditions(entity string, conds []wpolicy.Condition) (query.Where, bool) {
	out := make(query.Where, 0, len(conds))
	for _, c := range conds {
		col, ok := d.resolveResourceColumn(entity, c.Field)
		if !ok {
			return nil, false
		}
		cond, skip, valid := compileAllowCond(col, c.Operator, c.Value)
		if !valid {
			return nil, false
		}
		if skip {
			continue
		}
		out = append(out, cond)
	}
	return out, true
}

func (d *DataPlane) negateDenyConditions(entity string, conds []wpolicy.Condition) ([]query.Cond, bool) {
	var out []query.Cond
	for _, c := range conds {
		col, ok := d.resolveResourceColumn(entity, c.Field)
		if !ok {
			return nil, false
		}
		negated, neverMatches, valid := negateDenyCond(col, c.Operator, c.Value)
		if !valid {
			return nil, false
		}
		if neverMatches {
			return nil, true
		}
		out = append(out, negated...)
	}
	return out, true
}

func compileAllowCond(col string, op wpolicy.Operator, val any) (cond query.Cond, skip, ok bool) {
	switch op {
	case wpolicy.OpEquals:
		return query.Eq(col, val), false, val != nil
	case wpolicy.OpNotEquals:
		return query.Ne(col, val), false, val != nil
	case wpolicy.OpIn:
		items, isList := sliceValues(val)
		if !isList || len(items) == 0 {
			return query.Cond{}, false, false
		}
		return query.In(col, val), false, true
	case wpolicy.OpNotIn:
		items, isList := sliceValues(val)
		if !isList {
			return query.Cond{}, false, false
		}
		if len(items) == 0 {
			return query.Cond{}, true, true
		}
		return query.NotIn(col, val), false, true
	case wpolicy.OpContains:
		return query.Like(col, "%"+fmt.Sprint(val)+"%"), false, val != nil
	case wpolicy.OpStartsWith:
		return query.Like(col, fmt.Sprint(val)+"%"), false, val != nil
	case wpolicy.OpEndsWith:
		return query.Like(col, "%"+fmt.Sprint(val)), false, val != nil
	case wpolicy.OpGreaterThan:
		return query.Gt(col, val), false, val != nil
	case wpolicy.OpGTE:
		return query.Gte(col, val), false, val != nil
	case wpolicy.OpLessThan:
		return query.Lt(col, val), false, val != nil
	case wpolicy.OpLTE:
		return query.Lte(col, val), false, val != nil
	case wpolicy.OpExists:
		return query.IsNotNull(col), false, true
	case wpolicy.OpNotExists:
		return query.IsNull(col), false, true
	default:
		return query.Cond{}, false, false
	}
}

func negateDenyCond(col string, op wpolicy.Operator, val any) (conds []query.Cond, neverMatches, ok bool) {
	switch op {
	case wpolicy.OpEquals:
		if val == nil {
			return nil, false, false
		}
		return []query.Cond{query.Ne(col, val), query.IsNull(col)}, false, true
	case wpolicy.OpNotEquals:
		if val == nil {
			return nil, false, false
		}
		return []query.Cond{query.Eq(col, val)}, false, true
	case wpolicy.OpIn:
		items, isList := sliceValues(val)
		if !isList {
			return nil, false, false
		}
		if len(items) == 0 {
			return nil, true, true
		}
		return []query.Cond{query.NotIn(col, val), query.IsNull(col)}, false, true
	case wpolicy.OpNotIn:
		items, isList := sliceValues(val)
		if !isList || len(items) == 0 {
			return nil, false, false // empty not_in matches all => unconditional deny
		}
		return []query.Cond{query.In(col, val)}, false, true
	case wpolicy.OpGreaterThan:
		return []query.Cond{query.Lte(col, val), query.IsNull(col)}, false, val != nil
	case wpolicy.OpGTE:
		return []query.Cond{query.Lt(col, val), query.IsNull(col)}, false, val != nil
	case wpolicy.OpLessThan:
		return []query.Cond{query.Gte(col, val), query.IsNull(col)}, false, val != nil
	case wpolicy.OpLTE:
		return []query.Cond{query.Gt(col, val), query.IsNull(col)}, false, val != nil
	case wpolicy.OpExists:
		return []query.Cond{query.IsNull(col)}, false, true
	case wpolicy.OpNotExists:
		return []query.Cond{query.IsNotNull(col)}, false, true
	default:
		return nil, false, false
	}
}

func attributeFilterCond(col string, val any) (query.Cond, bool) {
	if items, isList := sliceValues(val); isList {
		if len(items) == 0 {
			return query.Cond{}, false
		}
		return query.In(col, val), true
	}
	return query.Eq(col, val), true
}

func combineAllowClauses(clauses []query.Where, allowedIDs []string) (where query.Where, pureIDs []string, ok bool) {
	if len(clauses) == 0 && len(allowedIDs) == 0 {
		return nil, nil, false
	}
	if len(clauses) == 0 {
		return nil, allowedIDs, true
	}
	all := make([]query.Where, 0, len(clauses)+1)
	all = append(all, clauses...)
	if len(allowedIDs) > 0 {
		all = append(all, query.Where{query.In(registry.ColumnID, allowedIDs)})
	}
	if len(all) == 1 {
		return all[0], nil, true
	}
	cnf := [][]query.Cond{{}}
	for _, clause := range all {
		next := make([][]query.Cond, 0, len(cnf)*len(clause))
		for _, dis := range cnf {
			for _, c := range clause {
				if len(next) >= maxCNFClauses {
					return nil, nil, false
				}
				merged := make([]query.Cond, len(dis)+1)
				copy(merged, dis)
				merged[len(dis)] = c
				next = append(next, merged)
			}
		}
		cnf = next
	}
	out := make(query.Where, 0, len(cnf))
	for _, dis := range cnf {
		if len(dis) == 1 {
			out = append(out, dis[0])
		} else {
			out = append(out, query.Or(dis...))
		}
	}
	return out, nil, true
}

func splitConditions(conds []wpolicy.Condition) (res, nonRes []wpolicy.Condition) {
	for _, c := range conds {
		if strings.HasPrefix(c.Field, "resource.") {
			res = append(res, c)
		} else {
			nonRes = append(nonRes, c)
		}
	}
	return res, nonRes
}

func evalNonResourceConditions(conds []wpolicy.Condition, req *warden.CheckRequest) (bool, error) {
	for _, c := range conds {
		actual := resolveNonResourceField(c.Field, req)
		ok, err := evalScalarCond(c.Operator, actual, c.Value)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func resolveNonResourceField(field string, req *warden.CheckRequest) any {
	parts := strings.SplitN(field, ".", 2)
	if len(parts) < 2 {
		return nil
	}
	switch parts[0] {
	case "subject":
		switch parts[1] {
		case "kind":
			return string(req.Subject.Kind)
		case "id":
			return req.Subject.ID
		default:
			if v, ok := req.Subject.Attributes[parts[1]]; ok {
				return v
			}
			if k, ok := strings.CutPrefix(parts[1], "attributes."); ok {
				return req.Subject.Attributes[k]
			}
		}
	case "action":
		if parts[1] == "name" {
			return req.Action.Name
		}
	case "context":
		if req.Context != nil {
			return req.Context[parts[1]]
		}
	}
	return nil
}

func evalScalarCond(op wpolicy.Operator, actual, expected any) (bool, error) {
	switch op {
	case wpolicy.OpEquals:
		return fmt.Sprint(actual) == fmt.Sprint(expected), nil
	case wpolicy.OpNotEquals:
		return fmt.Sprint(actual) != fmt.Sprint(expected), nil
	case wpolicy.OpIn:
		return inValues(actual, expected)
	case wpolicy.OpNotIn:
		found, err := inValues(actual, expected)
		return !found, err
	case wpolicy.OpContains:
		return strings.Contains(fmt.Sprint(actual), fmt.Sprint(expected)), nil
	case wpolicy.OpStartsWith:
		return strings.HasPrefix(fmt.Sprint(actual), fmt.Sprint(expected)), nil
	case wpolicy.OpEndsWith:
		return strings.HasSuffix(fmt.Sprint(actual), fmt.Sprint(expected)), nil
	case wpolicy.OpExists:
		return actual != nil, nil
	case wpolicy.OpNotExists:
		return actual == nil, nil
	case wpolicy.OpGreaterThan, wpolicy.OpGTE, wpolicy.OpLessThan, wpolicy.OpLTE:
		cmp, ok := compareNums(actual, expected)
		if !ok {
			return false, nil
		}
		switch op {
		case wpolicy.OpGreaterThan:
			return cmp > 0, nil
		case wpolicy.OpGTE:
			return cmp >= 0, nil
		case wpolicy.OpLessThan:
			return cmp < 0, nil
		default:
			return cmp <= 0, nil
		}
	default:
		return false, fmt.Errorf("wardenauthz: unsupported non-resource operator %q", op)
	}
}

func inValues(actual, expected any) (bool, error) {
	items, isList := sliceValues(expected)
	if !isList {
		return false, fmt.Errorf("wardenauthz: in/not_in requires a list, got %T", expected)
	}
	s := fmt.Sprint(actual)
	for _, item := range items {
		if fmt.Sprint(item) == s {
			return true, nil
		}
	}
	return false, nil
}

func sliceValues(v any) ([]any, bool) {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() || (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) {
		return nil, false
	}
	out := make([]any, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		out[i] = rv.Index(i).Interface()
	}
	return out, true
}

func compareNums(a, b any) (int, bool) {
	fa, okA := asFloat64(a)
	fb, okB := asFloat64(b)
	if !okA || !okB {
		return 0, false
	}
	switch {
	case fa < fb:
		return -1, true
	case fa > fb:
		return 1, true
	default:
		return 0, true
	}
}

func asFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case nil:
		return 0, false
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case float32:
		return float64(n), true
	case float64:
		return n, true
	case string:
		f, err := strconv.ParseFloat(n, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func policyMatchesAction(actions []string, action string) bool {
	if len(actions) == 0 {
		return true
	}
	for _, a := range actions {
		if a == "*" || matchGlob(a, action) {
			return true
		}
	}
	return false
}

func matchPolicyResource(resources []string, entity string) (allType bool, specificIDs []string) {
	if len(resources) == 0 {
		return true, nil
	}
	targetType := entity + ":*"
	prefix := entity + ":"
	for _, r := range resources {
		if r == "*" || r == entity || r == targetType || matchGlob(r, entity+":") || matchGlob(r, entity) {
			return true, nil
		}
		if rid, ok := strings.CutPrefix(r, prefix); ok && rid != "" {
			specificIDs = append(specificIDs, rid)
		}
	}
	return false, specificIDs
}

func idMatchCond(ids []string) query.Cond {
	if len(ids) == 1 {
		return query.Eq(registry.ColumnID, ids[0])
	}
	cp := make([]string, len(ids))
	copy(cp, ids)
	return query.In(registry.ColumnID, cp)
}

func idNotMatchCond(ids []string) query.Cond {
	if len(ids) == 1 {
		return query.Ne(registry.ColumnID, ids[0])
	}
	cp := make([]string, len(ids))
	copy(cp, ids)
	return query.NotIn(registry.ColumnID, cp)
}

// matchGlob mirrors warden's segment-aware trailing wildcard matching.
func matchGlob(pattern, value string) bool {
	if pattern == "*" || pattern == "*:*" || pattern == "*.*" || pattern == value {
		return true
	}
	if strings.HasSuffix(pattern, ":*") || strings.HasSuffix(pattern, ".*") {
		return strings.HasPrefix(value, strings.TrimSuffix(pattern, "*"))
	}
	if strings.HasSuffix(pattern, "*") && !strings.ContainsAny(pattern, ":.") {
		return strings.HasPrefix(value, strings.TrimSuffix(pattern, "*"))
	}
	return false
}

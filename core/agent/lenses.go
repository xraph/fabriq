package agent

import (
	"context"
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strings"

	"github.com/xraph/fabriq/core/query"
)

const lensNodePrefix = "lens:"

var lensNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

// DistillLens configures an isolated blue-green shadow distillation tree.
type DistillLens struct {
	Name          string
	RecipeVersion string
	FocusPrompt   string
	Budget        int
	Summarizer    Summarizer
}

// LensReport summarizes one BuildLens pass.
type LensReport struct {
	BuiltL0      int
	ScopeNodes   int
	ClusterNodes int
	TenantRolled bool
}

// PromoteLensReport summarizes one PromoteLens swap into the live digest tree.
type PromoteLensReport struct {
	Promoted      int
	PrunedLive    int
	CleanedShadow int
}

// ValidateLensName enforces safe lowercase identifiers matching ^[a-z0-9][a-z0-9_-]{0,31}$.
func ValidateLensName(name string) error {
	if !lensNamePattern.MatchString(name) {
		return fmt.Errorf("agent: invalid lens name %q (must match %s)", name, lensNamePattern.String())
	}
	return nil
}

// LensNodeID namespaces a canonical digest node ID under a shadow lens.
func LensNodeID(lensName, baseID string) string {
	return lensNodePrefix + lensName + ":" + baseID
}

// StripLensNodeID splits a shadow lens ID back into (lensName, baseID, true).
// Returns ok=false for live (non-lens) node IDs or malformed lens IDs.
func StripLensNodeID(id string) (lensName, baseID string, ok bool) {
	if !strings.HasPrefix(id, lensNodePrefix) {
		return "", "", false
	}
	rest := id[len(lensNodePrefix):]
	idx := strings.IndexByte(rest, ':')
	if idx <= 0 || idx+1 >= len(rest) {
		return "", "", false
	}
	return rest[:idx], rest[idx+1:], true
}

func isLensNodeID(id string) bool {
	return strings.HasPrefix(id, lensNodePrefix)
}

type focusSummarizer struct {
	base  Summarizer
	focus string
}

func (f focusSummarizer) Summarize(ctx context.Context, in SummaryInput) (string, error) {
	if f.focus != "" {
		if in.Level == LevelEntity {
			in.Raw = []byte("Focus: " + f.focus + "\n\n" + string(in.Raw))
		} else {
			in.Kind = in.Kind + " (Focus: " + f.focus + ")"
		}
	}
	return f.base.Summarize(ctx, in)
}

// BuildLens builds a complete isolated shadow distillation tree (L0 -> L1 -> L2)
// under lens:<lens.Name>:*. Unpromoted shadow nodes never leak into live
// Rollup, Map, Resolve, or Recall paths.
func (d *Distiller) BuildLens(ctx context.Context, lens DistillLens) (LensReport, error) {
	if err := ValidateLensName(lens.Name); err != nil {
		return LensReport{}, err
	}
	var rep LensReport
	sum := lens.Summarizer
	if sum == nil {
		sum = d.sum
	}
	if strings.TrimSpace(lens.FocusPrompt) != "" {
		sum = focusSummarizer{base: sum, focus: strings.TrimSpace(lens.FocusPrompt)}
	}
	recipe := lens.RecipeVersion
	if recipe == "" {
		recipe = d.cfg.RecipeVersion
	}
	recipe = recipe + ":lens:" + lens.Name

	budget := lens.Budget
	if budget <= 0 {
		budget = d.cfg.Budget
	}

	shadowL0s := make(map[string]digestRow)
	baseInputs := make([]ClusterInput, 0)

	// 1. Build shadow L0 nodes for all distillable entities.
	for _, e := range d.reg.All() {
		if e.Spec.Distill == nil {
			continue
		}
		ent, ok := d.reg.Get(e.Spec.Name)
		if !ok {
			continue
		}
		for offset := 0; ; offset += distillBatch {
			rows, err := listEntityVals(ctx, d.fab.Relational(), ent, distillBatch, offset)
			if err != nil {
				return rep, fmt.Errorf("agent: build lens %q list %q: %w", lens.Name, e.Spec.Name, err)
			}
			for _, vals := range rows {
				id, _ := vals["id"].(string)
				if id == "" {
					continue
				}
				raw := distillTextFor(e.Spec.Distill, vals)
				if strings.TrimSpace(raw) == "" {
					continue
				}
				gi := applyGuard(ctx, d.guard, GuardInput{
					Stage: GuardIngest, TenantID: tenantOf(ctx), Level: LevelEntity, Text: raw,
				}, d.cfg.FailOpenGuard)
				if gi.Blocked {
					if d.obs != nil {
						d.obs.GuardBlocked()
					}
					continue
				}
				b := e.Spec.Distill.Budget
				if lens.Budget > 0 {
					b = lens.Budget
				} else if b <= 0 {
					b = budget
				}
				summary, serr := summarizeText(ctx, sum, SummaryInput{
					Level: LevelEntity, Kind: KindEntityNode, Raw: []byte(gi.Text), Budget: b,
				})
				if serr != nil {
					return rep, fmt.Errorf("agent: build lens %q summarize %s/%s: %w", lens.Name, e.Spec.Name, id, serr)
				}
				ge := applyGuard(ctx, d.guard, GuardInput{
					Stage: GuardEmit, TenantID: tenantOf(ctx), Level: LevelEntity, Text: summary,
				}, d.cfg.FailOpenGuard)
				if ge.Blocked {
					if d.obs != nil {
						d.obs.GuardBlocked()
					}
					continue
				}
				baseL0 := L0ID(e.Spec.Name, id)
				shadowID := LensNodeID(lens.Name, baseL0)
				baseParents := d.l0Parents(e.Spec.Distill, vals)
				shadowParents := make([]string, len(baseParents))
				for i, p := range baseParents {
					shadowParents[i] = LensNodeID(lens.Name, p)
				}
				ch := L0ContentHash(recipe, SourceFieldHash(raw))
				args := persistArgs{
					id: shadowID, level: LevelEntity, kind: KindEntityNode,
					sourceKind: e.Spec.Name, sourceID: id,
					summaryText: ge.Text, contentHash: ch, parents: shadowParents,
				}
				vecs, eerr := embedTexts(ctx, d.emb, []string{ge.Text})
				if eerr != nil {
					return rep, fmt.Errorf("agent: build lens %q embed %s: %w", lens.Name, shadowID, eerr)
				}
				if len(vecs) != 1 {
					return rep, fmt.Errorf("agent: build lens %q embed %s: got %d vectors", lens.Name, shadowID, len(vecs))
				}
				if perr := d.persistSummaryVec(ctx, args, vecs[0]); perr != nil {
					return rep, perr
				}
				if row, rok, _ := d.getNode(ctx, shadowID); rok {
					shadowL0s[baseL0] = row
					baseInputs = append(baseInputs, ClusterInput{
						ID:      baseL0,
						SemHash: parseSemOrZero(row.SemHash),
						Vector:  vecs[0],
					})
				}
				rep.BuiltL0++
			}
			if len(rows) < distillBatch {
				break
			}
		}
	}

	if len(shadowL0s) == 0 {
		return rep, nil
	}

	shadowRootID := LensNodeID(lens.Name, TenantRootID())
	l1IDs := make([]string, 0)
	l1Map := make(map[string]digestRow)

	// 2. Scope rollups.
	scopeMembers := make(map[string][]string)
	for baseL0, row := range shadowL0s {
		for _, spid := range row.ParentIDs {
			_, basePID, ok := StripLensNodeID(spid)
			if ok && isScopeID(basePID) {
				scopeMembers[basePID] = append(scopeMembers[basePID], LensNodeID(lens.Name, baseL0))
			}
		}
	}
	shadowByID := make(map[string]digestRow, len(shadowL0s))
	for _, r := range shadowL0s {
		shadowByID[r.ID] = r
	}
	for baseSID, members := range scopeMembers {
		sort.Strings(members)
		name, val := parseScopeID(baseSID)
		shadowSID := LensNodeID(lens.Name, baseSID)
		row, rerr := d.buildShadowInternalNode(ctx, sum, recipe, budget, shadowSID, LevelScope, KindScopeNode, name, val, members, []string{shadowRootID}, shadowByID)
		if rerr != nil {
			return rep, rerr
		}
		if row != nil {
			l1IDs = append(l1IDs, shadowSID)
			l1Map[shadowSID] = *row
			rep.ScopeNodes++
		}
	}

	// 3. Cluster rollups.
	clusters, cerr := d.clusterer.Cluster(ctx, baseInputs, d.cfg.NoiseFloor)
	if cerr != nil {
		return rep, fmt.Errorf("agent: build lens %q cluster: %w", lens.Name, cerr)
	}
	for _, cl := range clusters {
		shadowCID := LensNodeID(lens.Name, cl.ID)
		members := make([]string, len(cl.Members))
		for i, mid := range cl.Members {
			members[i] = LensNodeID(lens.Name, mid)
		}
		sort.Strings(members)
		row, rerr := d.buildShadowInternalNode(ctx, sum, recipe, budget, shadowCID, LevelScope, KindClusterNode, "", "", members, []string{shadowRootID}, shadowByID)
		if rerr != nil {
			return rep, rerr
		}
		if row != nil {
			l1IDs = append(l1IDs, shadowCID)
			l1Map[shadowCID] = *row
			rep.ClusterNodes++
		}
	}

	// 4. Tenant root rollup.
	sort.Strings(l1IDs)
	if len(l1IDs) > 0 {
		rootRow, rerr := d.buildShadowInternalNode(ctx, sum, recipe, budget, shadowRootID, LevelTenant, KindTenantNode, "", "", l1IDs, nil, l1Map)
		if rerr != nil {
			return rep, rerr
		}
		rep.TenantRolled = rootRow != nil
	}
	return rep, nil
}

func (d *Distiller) buildShadowInternalNode(
	ctx context.Context,
	sum Summarizer,
	recipe string,
	budget int,
	id string,
	level int,
	kind string,
	scopeName string,
	scopeID string,
	childIDs []string,
	parentIDs []string,
	idx map[string]digestRow,
) (*digestRow, error) {
	children := make([]ChildDigest, 0, len(childIDs))
	hashes := make([]string, 0, len(childIDs))
	var rawParts []string
	for _, cid := range childIDs {
		crow, ok := idx[cid]
		if !ok {
			continue
		}
		txt, rerr := d.retrieveSummary(ctx, crow.SummaryHash)
		if rerr != nil {
			return nil, rerr
		}
		children = append(children, ChildDigest{ID: cid, Kind: crow.Kind, Summary: txt})
		hashes = append(hashes, crow.ContentHash)
		rawParts = append(rawParts, txt)
	}
	if len(children) == 0 {
		return nil, nil
	}
	ch := RollupContentHash(recipe, hashes)
	gi := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardIngest, TenantID: tenantOf(ctx), Level: level,
		Scope: ScopeRef{Name: scopeName, ID: scopeID}, Text: strings.Join(rawParts, "\n"),
	}, d.cfg.FailOpenGuard)
	if gi.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return nil, nil
	}
	summary, serr := summarizeText(ctx, sum, SummaryInput{
		Level: level, Kind: kind, Scope: ScopeRef{Name: scopeName, ID: scopeID},
		Children: children, Budget: budget,
	})
	if serr != nil {
		return nil, fmt.Errorf("agent: summarize shadow node %s: %w", id, serr)
	}
	ge := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardEmit, TenantID: tenantOf(ctx), Level: level,
		Scope: ScopeRef{Name: scopeName, ID: scopeID}, Text: summary,
	}, d.cfg.FailOpenGuard)
	if ge.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return nil, nil
	}
	args := persistArgs{
		id: id, level: level, kind: kind,
		scopeName: scopeName, scopeID: scopeID,
		summaryText: ge.Text, contentHash: ch,
		parents: parentIDs, children: childIDs,
	}
	if err := d.persistSummary(ctx, args); err != nil {
		return nil, err
	}
	row, _, gerr := d.getNode(ctx, id)
	if gerr != nil {
		return nil, gerr
	}
	return &row, nil
}

// PromoteLens swaps a built shadow lens into the live digest tree by copying
// SummaryHash, ContentHash, SemHash, Tokens, stripped hierarchy links, and
// stored vectors with zero new Summarizer or Embedder calls. Obsolete live
// nodes are pruned and all shadow nodes for lensName are removed.
func (d *Distiller) PromoteLens(ctx context.Context, lensName string) (PromoteLensReport, error) {
	if err := ValidateLensName(lensName); err != nil {
		return PromoteLensReport{}, err
	}
	var rep PromoteLensReport
	allRows, err := d.listAllRawDigestRows(ctx)
	if err != nil {
		return rep, err
	}

	var shadowRows []digestRow
	var liveRows []digestRow
	for _, r := range allRows {
		if ln, _, ok := StripLensNodeID(r.ID); ok {
			if ln == lensName {
				shadowRows = append(shadowRows, r)
			}
			continue
		}
		liveRows = append(liveRows, r)
	}
	if len(shadowRows) == 0 {
		return rep, fmt.Errorf("agent: lens %q has no shadow nodes to promote", lensName)
	}

	promoted := make(map[string]bool, len(shadowRows))
	for _, sr := range shadowRows {
		_, baseID, _ := StripLensNodeID(sr.ID)
		liveRow := sr
		liveRow.ID = baseID
		liveRow.ChildIDs = stripIDSlice(lensName, sr.ChildIDs)
		liveRow.ParentIDs = stripIDSlice(lensName, sr.ParentIDs)
		if uerr := d.upsertNode(ctx, liveRow); uerr != nil {
			return rep, fmt.Errorf("agent: promote lens %q node %s: %w", lensName, baseID, uerr)
		}
		if vec, verr := d.fab.Vector().Get(ctx, DigestEntity, sr.ID); verr == nil && len(vec) > 0 {
			if upErr := d.fab.Vector().Upsert(ctx, DigestEntity, baseID, vec, nil); upErr != nil {
				return rep, fmt.Errorf("agent: promote lens %q vector %s: %w", lensName, baseID, upErr)
			}
		}
		promoted[baseID] = true
		rep.Promoted++
	}

	for _, lr := range liveRows {
		if promoted[lr.ID] {
			continue
		}
		if derr := d.deleteNode(ctx, lr.ID); derr != nil {
			return rep, fmt.Errorf("agent: promote lens %q prune live %s: %w", lensName, lr.ID, derr)
		}
		rep.PrunedLive++
	}

	for _, sr := range shadowRows {
		if derr := d.deleteNode(ctx, sr.ID); derr != nil {
			return rep, fmt.Errorf("agent: promote lens %q clean shadow %s: %w", lensName, sr.ID, derr)
		}
		rep.CleanedShadow++
	}
	return rep, nil
}

func stripIDSlice(lensName string, ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if ln, base, ok := StripLensNodeID(id); ok && ln == lensName {
			out = append(out, base)
		} else {
			out = append(out, id)
		}
	}
	return out
}

func (d *Distiller) listAllRawDigestRows(ctx context.Context) ([]digestRow, error) {
	ent, ok := d.reg.Get(DigestEntity)
	if !ok {
		return nil, fmt.Errorf("agent: %q not registered", DigestEntity)
	}
	mt := ent.Binding.ModelType()
	var out []digestRow
	for offset := 0; ; offset += mapBatch {
		slicePtr := reflect.New(reflect.SliceOf(mt))
		q := query.ListQuery{Limit: mapBatch, Offset: offset}
		if err := d.fab.Relational().List(ctx, DigestEntity, q, slicePtr.Interface()); err != nil {
			return nil, err
		}
		slice := slicePtr.Elem()
		for i := 0; i < slice.Len(); i++ {
			vals, verr := ent.Binding.ValuesByColumn(slice.Index(i).Interface())
			if verr != nil {
				return nil, verr
			}
			out = append(out, digestRowFromVals(vals))
		}
		if slice.Len() < mapBatch {
			break
		}
	}
	return out, nil
}

// MapLens returns the outline of a shadow lens tree with canonical stripped IDs.
func (t *Toolkit) MapLens(ctx context.Context, lensName string, req MapRequest) ([]MapLine, error) {
	if err := ValidateLensName(lensName); err != nil {
		return nil, err
	}
	all, err := t.listAllDigestRowsRaw(ctx)
	if err != nil {
		return nil, err
	}
	lines := make([]MapLine, 0)
	for _, row := range all {
		ln, baseID, ok := StripLensNodeID(row.ID)
		if !ok || ln != lensName {
			continue
		}
		if req.Scope != "" && baseID != TenantRootID() && row.ScopeID != req.Scope {
			continue
		}
		line := mapLineFromRow(row)
		line.ID = baseID
		if known, exists := req.KnownHashes[baseID]; exists && known == row.ContentHash {
			line.Unchanged = true
		}
		lines = append(lines, line)
	}
	sort.Slice(lines, func(i, j int) bool {
		if lines[i].Level != lines[j].Level {
			return lines[i].Level < lines[j].Level
		}
		return lines[i].ID < lines[j].ID
	})
	return lines, nil
}

// DigestLens inspects one node inside a shadow lens tree. nodeID may be either
// a canonical digest ID (e.g. "digest:2:tenant") or already namespaced under lensName.
func (t *Toolkit) DigestLens(ctx context.Context, lensName, nodeID string) (DigestView, error) {
	if err := ValidateLensName(lensName); err != nil {
		return DigestView{}, err
	}
	shadowID := nodeID
	if ln, _, ok := StripLensNodeID(nodeID); !ok || ln != lensName {
		shadowID = LensNodeID(lensName, nodeID)
	}
	row, ok, err := t.getDigestRow(ctx, shadowID)
	if err != nil {
		return DigestView{}, err
	}
	if !ok {
		return DigestView{}, fmt.Errorf("agent: digest lens %q: node %q not found", lensName, nodeID)
	}
	summary, serr := t.retrieveSummary(ctx, row.SummaryHash)
	if serr != nil {
		return DigestView{}, serr
	}
	nodeLine := mapLineFromRow(row)
	if _, base, stripped := StripLensNodeID(row.ID); stripped {
		nodeLine.ID = base
	}
	children := make([]DigestChild, 0, len(row.ChildIDs))
	for _, cid := range row.ChildIDs {
		crow, cok, cerr := t.getDigestRow(ctx, cid)
		if cerr != nil {
			return DigestView{}, cerr
		}
		if !cok {
			continue
		}
		csum, rerr := t.retrieveSummary(ctx, crow.SummaryHash)
		if rerr != nil {
			return DigestView{}, rerr
		}
		displayID := crow.ID
		if _, base, stripped := StripLensNodeID(crow.ID); stripped {
			displayID = base
		}
		children = append(children, DigestChild{
			ID:          displayID,
			Level:       crow.Level,
			Kind:        crow.Kind,
			Scope:       crow.ScopeID,
			ChildCount:  len(crow.ChildIDs),
			Tokens:      crow.Tokens,
			Summary:     csum,
			ContentHash: crow.ContentHash,
			SemHash:     crow.SemHash,
		})
	}
	return DigestView{Node: nodeLine, Summary: summary, Children: children}, nil
}

func (t *Toolkit) listAllDigestRowsRaw(ctx context.Context) ([]digestRow, error) {
	ent, ok := t.reg.Get(DigestEntity)
	if !ok {
		return nil, nil
	}
	var all []digestRow
	for offset := 0; ; offset += mapBatch {
		rows, err := listEntityVals(ctx, t.fab.Relational(), ent, mapBatch, offset)
		if err != nil {
			return nil, err
		}
		for _, m := range rows {
			all = append(all, digestRowFromVals(m))
		}
		if len(rows) < mapBatch {
			break
		}
	}
	return all, nil
}

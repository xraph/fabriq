package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xraph/fabriq/core/document"
	"github.com/xraph/fabriq/core/history"
	"github.com/xraph/fabriq/core/insights"
)

// DocumentDistillInput describes a standalone document to distill into an L0
// digest node without requiring a separate entity table row.
type DocumentDistillInput struct {
	ID       string
	Title    string
	FolderID string
	MimeType string
	Text     string
	Scopes   map[string]string
	Budget   int
}

// DistillDocument distills doc into L0ID("document", doc.ID), linking
// ScopeID("folder", doc.FolderID) (when FolderID is non-empty) plus any custom
// Scopes entries. Repeat calls with identical content short-circuit cleanly.
// Guard vetoes fail closed and store nothing.
func (d *Distiller) DistillDocument(ctx context.Context, doc DocumentDistillInput) (bool, error) {
	if strings.TrimSpace(doc.ID) == "" {
		return false, fmt.Errorf("agent: distill document: empty ID")
	}
	raw := strings.TrimSpace(strings.TrimSpace(doc.Title) + "\n" + strings.TrimSpace(doc.Text))
	if raw == "" {
		return false, nil
	}
	nodeID := L0ID("document", doc.ID)
	contentHash := L0ContentHash(d.cfg.RecipeVersion, SourceFieldHash(raw))
	if existing, ok, err := d.getNode(ctx, nodeID); err != nil {
		return false, err
	} else if ok && existing.ContentHash == contentHash {
		if d.obs != nil {
			d.obs.ShortCircuited()
		}
		return false, nil
	}

	gi := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardIngest, TenantID: tenantOf(ctx), Level: LevelEntity, Text: raw,
	}, d.cfg.FailOpenGuard)
	if gi.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return false, nil
	}

	budget := doc.Budget
	if budget <= 0 {
		budget = d.cfg.Budget
	}
	if d.obs != nil {
		d.obs.Summarized()
	}
	summary, err := summarizeText(ctx, d.sum, SummaryInput{
		Level: LevelEntity, Kind: KindEntityNode, Raw: []byte(gi.Text), Budget: budget,
	})
	if err != nil {
		return false, fmt.Errorf("agent: summarize document %q: %w", doc.ID, err)
	}

	ge := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardEmit, TenantID: tenantOf(ctx), Level: LevelEntity, Text: summary,
	}, d.cfg.FailOpenGuard)
	if ge.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return false, nil
	}

	parents := buildDocumentParents(doc.FolderID, doc.Scopes)
	args := persistArgs{
		id:          nodeID,
		level:       LevelEntity,
		kind:        KindEntityNode,
		sourceKind:  "document",
		sourceID:    doc.ID,
		summaryText: ge.Text,
		contentHash: contentHash,
		parents:     parents,
	}
	if perr := d.persistSummary(ctx, args); perr != nil {
		return false, perr
	}
	if d.obs != nil {
		d.obs.NodeBuilt()
	}
	return true, nil
}

func buildDocumentParents(folderID string, scopes map[string]string) []string {
	seen := make(map[string]bool)
	var parents []string
	if f := strings.TrimSpace(folderID); f != "" {
		pid := ScopeID("folder", f)
		seen[pid] = true
		parents = append(parents, pid)
	}
	keys := make([]string, 0, len(scopes))
	for k := range scopes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		name := strings.TrimSpace(k)
		val := strings.TrimSpace(scopes[k])
		if name == "" || val == "" {
			continue
		}
		pid := ScopeID(name, val)
		if !seen[pid] {
			seen[pid] = true
			parents = append(parents, pid)
		}
	}
	return parents
}

// QuantitativePoint is one timestamped numeric observation.
type QuantitativePoint struct {
	Timestamp int64
	Value     float64
}

// QuantitativeSignal groups ordered observations for a single metric.
type QuantitativeSignal struct {
	Metric     string
	Unit       string
	Points     []QuantitativePoint
	ZThreshold float64 // defaults to 2.0 when <= 0
}

const defaultZThreshold = 2.0

// SynthesizeQuantitativeDigest computes deterministic statistics (mean, stddev,
// min, max, trend delta, and z-score anomalies) for a scope's numeric signals
// and returns a structured EpistemicDigest.
func SynthesizeQuantitativeDigest(scopeName, scopeID string, signals []QuantitativeSignal) EpistemicDigest {
	var narrativeParts []string
	var claims []EpistemicClaim
	var anomalies []string

	cit := Citation{Entity: "scope", ID: scopeName + ":" + scopeID}
	for _, sig := range signals {
		if len(sig.Points) == 0 {
			continue
		}
		zThresh := sig.ZThreshold
		if zThresh <= 0 {
			zThresh = defaultZThreshold
		}
		var sum, minV, maxV float64
		minV = sig.Points[0].Value
		maxV = sig.Points[0].Value
		for _, p := range sig.Points {
			sum += p.Value
			if p.Value < minV {
				minV = p.Value
			}
			if p.Value > maxV {
				maxV = p.Value
			}
		}
		n := float64(len(sig.Points))
		mean := sum / n
		var varSum float64
		for _, p := range sig.Points {
			diff := p.Value - mean
			varSum += diff * diff
		}
		stddev := math.Sqrt(varSum / n)
		delta := sig.Points[len(sig.Points)-1].Value - sig.Points[0].Value
		unit := strings.TrimSpace(sig.Unit)
		suffix := ""
		if unit != "" {
			suffix = " " + unit
		}
		stmt := fmt.Sprintf("%s: mean=%.2f%s stddev=%.2f min=%.2f max=%.2f delta=%+.2f (n=%d)",
			sig.Metric, mean, suffix, stddev, minV, maxV, delta, len(sig.Points))
		narrativeParts = append(narrativeParts, stmt)
		claims = append(claims, EpistemicClaim{
			Statement:  stmt,
			Citations:  []Citation{cit},
			Confidence: 1.0,
		})
		if stddev > 0 {
			for _, p := range sig.Points {
				z := (p.Value - mean) / stddev
				if math.Abs(z) >= zThresh {
					anomalies = append(anomalies, fmt.Sprintf(
						"%s outlier at t=%d: %.2f%s (z=%+.2f, mean=%.2f)",
						sig.Metric, p.Timestamp, p.Value, suffix, z, mean,
					))
				}
			}
		}
	}

	narrative := fmt.Sprintf("Quantitative profile for %s=%s.", scopeName, scopeID)
	if len(narrativeParts) > 0 {
		narrative += " " + strings.Join(narrativeParts, "; ")
	}
	return EpistemicDigest{
		Narrative: narrative,
		Claims:    claims,
		Anomalies: anomalies,
	}
}

// DistillQuantitativeScope synthesizes an EpistemicDigest over signals, runs
// Guard (ingest + emit) fail-closed, short-circuits on unchanged ContentHash,
// and stores the node at L0ID("timeseries", scopeName+":"+scopeID) parented to
// ScopeID(scopeName, scopeID).
func (d *Distiller) DistillQuantitativeScope(ctx context.Context, scopeName, scopeID string, signals []QuantitativeSignal) (bool, error) {
	scopeName = strings.TrimSpace(scopeName)
	scopeID = strings.TrimSpace(scopeID)
	if scopeName == "" || scopeID == "" {
		return false, fmt.Errorf("agent: distill quantitative scope requires non-empty scopeName and scopeID")
	}
	if len(signals) == 0 {
		return false, nil
	}
	ep := SynthesizeQuantitativeDigest(scopeName, scopeID, signals)
	encoded := FormatEpistemicDigest(ep)

	nodeID := L0ID("timeseries", scopeName+":"+scopeID)
	contentHash := L0ContentHash(d.cfg.RecipeVersion, SourceFieldHash(encoded))
	if existing, ok, err := d.getNode(ctx, nodeID); err != nil {
		return false, err
	} else if ok && existing.ContentHash == contentHash {
		if d.obs != nil {
			d.obs.ShortCircuited()
		}
		return false, nil
	}

	gi := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardIngest, TenantID: tenantOf(ctx), Level: LevelEntity,
		Scope: ScopeRef{Name: scopeName, ID: scopeID}, Text: encoded,
	}, d.cfg.FailOpenGuard)
	if gi.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return false, nil
	}

	ge := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardEmit, TenantID: tenantOf(ctx), Level: LevelEntity,
		Scope: ScopeRef{Name: scopeName, ID: scopeID}, Text: gi.Text,
	}, d.cfg.FailOpenGuard)
	if ge.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return false, nil
	}

	args := persistArgs{
		id:          nodeID,
		level:       LevelEntity,
		kind:        KindEntityNode,
		sourceKind:  "timeseries",
		sourceID:    scopeName + ":" + scopeID,
		summaryText: ge.Text,
		contentHash: contentHash,
		parents:     []string{ScopeID(scopeName, scopeID)},
	}
	if err := d.persistSummary(ctx, args); err != nil {
		return false, err
	}
	if d.obs != nil {
		d.obs.NodeBuilt()
	}
	return true, nil
}

// HistoryRevision captures one versioned snapshot of an entity for bi-temporal
// diff synthesis.
type HistoryRevision struct {
	Version   int64
	ValidFrom string
	Fields    map[string]any
}

// SynthesizeHistoryDiff compares ordered entity revisions and produces
// bi-temporal EpistemicClaim entries recording ValidFrom, Citations, and
// SupersededBy whenever a field value changes across versions.
func SynthesizeHistoryDiff(entity, id string, revisions []HistoryRevision) []EpistemicClaim {
	if len(revisions) == 0 {
		return nil
	}
	ordered := make([]HistoryRevision, len(revisions))
	copy(ordered, revisions)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Version < ordered[j].Version })

	type fieldState struct {
		value     string
		version   int64
		validFrom string
	}
	active := make(map[string]fieldState)
	var claims []EpistemicClaim

	for _, rev := range ordered {
		keys := make([]string, 0, len(rev.Fields))
		for k := range rev.Fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			val := fmt.Sprintf("%v", rev.Fields[k])
			prev, exists := active[k]
			if !exists {
				active[k] = fieldState{value: val, version: rev.Version, validFrom: rev.ValidFrom}
				continue
			}
			if prev.value != val {
				nextCit := Citation{Entity: entity, ID: id, Version: rev.Version}
				claims = append(claims, EpistemicClaim{
					Statement:    fmt.Sprintf("%s changed from %q to %q", k, prev.value, val),
					Citations:    []Citation{{Entity: entity, ID: id, Version: prev.version}},
					ValidFrom:    prev.validFrom,
					SupersededBy: nextCit.String(),
					Confidence:   1.0,
				})
				active[k] = fieldState{value: val, version: rev.Version, validFrom: rev.ValidFrom}
			}
		}
	}

	// Emit current active field claims.
	activeKeys := make([]string, 0, len(active))
	for k := range active {
		activeKeys = append(activeKeys, k)
	}
	sort.Strings(activeKeys)
	for _, k := range activeKeys {
		st := active[k]
		claims = append(claims, EpistemicClaim{
			Statement:  fmt.Sprintf("%s is %q", k, st.value),
			Citations:  []Citation{{Entity: entity, ID: id, Version: st.version}},
			ValidFrom:  st.validFrom,
			Confidence: 1.0,
		})
	}
	return claims
}

// DistillCRDTDocument snapshots a collaborative CRDT document from store and
// distills its merged state through DistillDocument.
func (d *Distiller) DistillCRDTDocument(ctx context.Context, store document.Store, docID, title, folderID string, scopes map[string]string, budget int) (bool, error) {
	if store == nil {
		return false, fmt.Errorf("agent: distill CRDT document requires a non-nil document.Store")
	}
	if strings.TrimSpace(docID) == "" {
		return false, fmt.Errorf("agent: distill CRDT document: empty docID")
	}
	mat, err := store.Snapshot(ctx, docID)
	if err != nil {
		return false, fmt.Errorf("agent: snapshot CRDT document %q: %w", docID, err)
	}
	text := extractDocumentText(mat.Snapshot)
	if strings.TrimSpace(text) == "" {
		return false, nil
	}
	return d.DistillDocument(ctx, DocumentDistillInput{
		ID:       docID,
		Title:    title,
		FolderID: folderID,
		MimeType: "application/vnd.fabriq.crdt+json",
		Text:     text,
		Scopes:   scopes,
		Budget:   budget,
	})
}

func extractDocumentText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return string(raw)
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		if m[k] == nil {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s: %v", k, m[k]))
	}
	return strings.Join(parts, "\n")
}

// SignalsFromInsightFacts projects numeric measures from non-deleted
// insights.Fact records into timestamp-ordered QuantitativeSignal slices.
func SignalsFromInsightFacts(facts []insights.Fact, measures []string, zThreshold float64) []QuantitativeSignal {
	if len(facts) == 0 || len(measures) == 0 {
		return nil
	}
	byMeasure := make(map[string][]QuantitativePoint, len(measures))
	for _, f := range facts {
		if f.Deleted || len(f.Payload) == 0 {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal(f.Payload, &m); err != nil {
			continue
		}
		ts := f.At.Unix()
		for _, name := range measures {
			v, ok := toFloat64(m[name])
			if !ok {
				continue
			}
			byMeasure[name] = append(byMeasure[name], QuantitativePoint{Timestamp: ts, Value: v})
		}
	}
	out := make([]QuantitativeSignal, 0, len(measures))
	for _, name := range measures {
		pts := byMeasure[name]
		if len(pts) == 0 {
			continue
		}
		sort.SliceStable(pts, func(i, j int) bool { return pts[i].Timestamp < pts[j].Timestamp })
		out = append(out, QuantitativeSignal{
			Metric:     name,
			Points:     pts,
			ZThreshold: zThreshold,
		})
	}
	return out
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return 0, false
		}
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case string:
		parsed, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
			return 0, false
		}
		return parsed, true
	default:
		return 0, false
	}
}

// SynthesizeHistoryRecords converts immutable history.VersionRecord snapshots
// into bi-temporal EpistemicClaim entries, including deletion transitions.
func SynthesizeHistoryRecords(entity, id string, records []history.VersionRecord) ([]EpistemicClaim, error) {
	if len(records) == 0 {
		return nil, nil
	}
	ordered := make([]history.VersionRecord, len(records))
	copy(ordered, records)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Version < ordered[j].Version })

	var revs []HistoryRevision
	var delClaims []EpistemicClaim
	for _, rec := range ordered {
		validFrom := ""
		if !rec.RecordedAt.IsZero() {
			validFrom = rec.RecordedAt.UTC().Format(time.RFC3339)
		}
		if rec.Deleted {
			delClaims = append(delClaims, EpistemicClaim{
				Statement:  fmt.Sprintf("%s:%s was deleted at v%d", entity, id, rec.Version),
				Citations:  []Citation{{Entity: entity, ID: id, Version: rec.Version}},
				ValidFrom:  validFrom,
				Confidence: 1.0,
			})
			continue
		}
		var fields map[string]any
		if len(rec.Payload) > 0 {
			if err := json.Unmarshal(rec.Payload, &fields); err != nil {
				return nil, fmt.Errorf("agent: decode history record %s:%s@v%d: %w", entity, id, rec.Version, err)
			}
		}
		revs = append(revs, HistoryRevision{
			Version:   rec.Version,
			ValidFrom: validFrom,
			Fields:    fields,
		})
	}
	claims := SynthesizeHistoryDiff(entity, id, revs)
	return append(claims, delClaims...), nil
}

// DistillHistoryEntity loads an entity's version history from store, synthesizes
// bi-temporal claims into an EpistemicDigest, runs Guard (ingest + emit)
// fail-closed, short-circuits on unchanged ContentHash, and persists the node
// at L0ID("history", entity+":"+id).
func (d *Distiller) DistillHistoryEntity(ctx context.Context, store history.HistoryStore, entity, id string, scopes map[string]string) (bool, error) {
	if store == nil {
		return false, fmt.Errorf("agent: distill history requires a non-nil HistoryStore")
	}
	entity = strings.TrimSpace(entity)
	id = strings.TrimSpace(id)
	if entity == "" || id == "" {
		return false, fmt.Errorf("agent: distill history requires non-empty entity and id")
	}
	records, err := store.ListVersions(ctx, entity, id)
	if err != nil {
		return false, fmt.Errorf("agent: list history %s/%s: %w", entity, id, err)
	}
	if len(records) == 0 {
		return false, nil
	}
	claims, serr := SynthesizeHistoryRecords(entity, id, records)
	if serr != nil {
		return false, serr
	}
	ep := EpistemicDigest{
		Narrative: fmt.Sprintf("Version history for %s:%s (%d revisions).", entity, id, len(records)),
		Claims:    claims,
	}
	encoded := FormatEpistemicDigest(ep)
	nodeID := L0ID("history", entity+":"+id)
	contentHash := L0ContentHash(d.cfg.RecipeVersion, SourceFieldHash(encoded))
	if existing, ok, gerr := d.getNode(ctx, nodeID); gerr != nil {
		return false, gerr
	} else if ok && existing.ContentHash == contentHash {
		if d.obs != nil {
			d.obs.ShortCircuited()
		}
		return false, nil
	}

	gi := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardIngest, TenantID: tenantOf(ctx), Level: LevelEntity, Text: encoded,
	}, d.cfg.FailOpenGuard)
	if gi.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return false, nil
	}
	ge := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardEmit, TenantID: tenantOf(ctx), Level: LevelEntity, Text: gi.Text,
	}, d.cfg.FailOpenGuard)
	if ge.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return false, nil
	}

	args := persistArgs{
		id:          nodeID,
		level:       LevelEntity,
		kind:        KindEntityNode,
		sourceKind:  "history",
		sourceID:    entity + ":" + id,
		summaryText: ge.Text,
		contentHash: contentHash,
		parents:     buildDocumentParents("", scopes),
	}
	if perr := d.persistSummary(ctx, args); perr != nil {
		return false, perr
	}
	if d.obs != nil {
		d.obs.NodeBuilt()
	}
	return true, nil
}

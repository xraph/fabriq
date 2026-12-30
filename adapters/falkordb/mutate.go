package falkordb

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xraph/fabriq/core/projection"
)

// This file is the ONLY place graph dialect lives. Appliers emit
// engine-neutral mutations; cypherFor translates them into the openCypher
// COMMON SUBSET (no FalkorDB-specific functions), which is what the
// adapters/graphtest conformance suite gates. Swapping in Memgraph, Neo4j
// or Kùzu means re-implementing this translation against the same suite.
//
// Replay safety: every write is gated on the aggregate node/relationship's
// stored version (<= incoming), so at-least-once delivery and out-of-order
// retries cannot regress the graph.

// identPattern validates labels, relationship types, property keys and
// parameter names. They are interpolated into Cypher text (identifiers
// cannot be parameterized); everything else travels as a parameter.
var (
	identPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
	paramPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,65}$`)
)

func validIdent(s string) bool { return identPattern.MatchString(s) }
func validParam(s string) bool { return paramPattern.MatchString(s) }

// tombstoneLabel holds monotonic delete watermarks inside the graph so
// out-of-order upserts cannot resurrect deleted nodes or reified relationships.
const tombstoneLabel = "_FabriqTombstone"

func nodeTombstoneID(label, id string) string {
	return fmt.Sprintf("node:%d:%s:%d:%s", len(label), label, len(id), id)
}

func relTombstoneID(entity, id string) string {
	return fmt.Sprintf("rel:%d:%s:%d:%s", len(entity), entity, len(id), id)
}

func prepareNodeUpsertParts(mut projection.NodeUpsert) (params map[string]any, sets, removeLabels []string, err error) {
	if !validIdent(mut.Label) {
		return nil, nil, nil, fmt.Errorf("fabriq: invalid graph label %q", mut.Label)
	}
	extraSet := make(map[string]struct{}, len(mut.ExtraLabels))
	for _, l := range mut.ExtraLabels {
		if !validIdent(l) {
			return nil, nil, nil, fmt.Errorf("fabriq: invalid extra label %q", l)
		}
		extraSet[l] = struct{}{}
	}
	removeLabels = make([]string, 0, len(mut.RemoveLabels))
	removeSeen := make(map[string]struct{}, len(mut.RemoveLabels))
	for _, l := range mut.RemoveLabels {
		if !validIdent(l) {
			return nil, nil, nil, fmt.Errorf("fabriq: invalid remove label %q", l)
		}
		if l == mut.Label {
			return nil, nil, nil, fmt.Errorf("fabriq: cannot remove primary identity label %q", l)
		}
		if _, keep := extraSet[l]; keep {
			continue
		}
		if _, dup := removeSeen[l]; dup {
			continue
		}
		removeSeen[l] = struct{}{}
		removeLabels = append(removeLabels, l)
	}
	sort.Strings(removeLabels)

	params = map[string]any{
		"id":      mut.ID,
		"version": mut.Version,
		"tomb_id": nodeTombstoneID(mut.Label, mut.ID),
	}
	keys := make([]string, 0, len(mut.Props))
	for k := range mut.Props {
		if validIdent(k) && k != "id" && k != "version" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	sets = make([]string, 0, 1+len(keys)+len(mut.ExtraLabels))
	sets = append(sets, "n.version = $version")
	for _, k := range keys {
		if mut.Props[k] == nil {
			sets = append(sets, fmt.Sprintf("n.%s = null", k))
			continue
		}
		nv, nerr := normalizePropValue(mut.Props[k])
		if nerr != nil {
			return nil, nil, nil, fmt.Errorf("fabriq: property %q: %w", k, nerr)
		}
		params["p_"+k] = nv
		sets = append(sets, fmt.Sprintf("n.%s = $p_%s", k, k))
	}
	for _, l := range mut.ExtraLabels {
		sets = append(sets, "n:"+l)
	}
	return params, sets, removeLabels, nil
}

func formatRemoveLabelsClause(removeLabels []string) string {
	if len(removeLabels) == 0 {
		return ""
	}
	removes := make([]string, len(removeLabels))
	for i, l := range removeLabels {
		removes[i] = "n:" + l
	}
	return "\nREMOVE " + strings.Join(removes, ", ")
}

// cypherForReplaceLabelsCAS renders a version- and label-set-checked Cypher
// update for ReplaceExtraLabels so concurrent label mutations retry cleanly
// instead of losing updates.
func cypherForReplaceLabelsCAS(mut projection.NodeUpsert, observedExists bool, observedVer int64, observedLabels []string) (cypher string, params map[string]any, err error) {
	params, sets, removeLabels, err := prepareNodeUpsertParts(mut)
	if err != nil {
		return "", nil, err
	}
	if !observedExists {
		cy := fmt.Sprintf(`OPTIONAL MATCH (t:%s {id: $tomb_id})
WITH coalesce(t.version, 0) AS tomb_v
WHERE tomb_v < $version
MERGE (n:%s {id: $id})
WITH n
WHERE coalesce(n.version, 0) = 0 AND size(labels(n)) = 1`, tombstoneLabel, mut.Label)
		if len(sets) > 0 {
			cy += "\nSET " + strings.Join(sets, ", ")
		}
		cy += formatRemoveLabelsClause(removeLabels)
		cy += "\nRETURN 1 AS ok"
		return cy, params, nil
	}
	labelList := append([]string(nil), observedLabels...)
	sort.Strings(labelList)
	params["expected_version"] = observedVer
	params["expected_label_count"] = len(labelList)
	params["expected_labels"] = labelList
	cy := fmt.Sprintf(`OPTIONAL MATCH (t:%s {id: $tomb_id})
WITH coalesce(t.version, 0) AS tomb_v
WHERE tomb_v < $version
MATCH (n:%s {id: $id})
WHERE coalesce(n.version, 0) = $expected_version AND size(labels(n)) = $expected_label_count AND ALL(l IN labels(n) WHERE l IN $expected_labels)`, tombstoneLabel, mut.Label)
	if len(sets) > 0 {
		cy += "\nSET " + strings.Join(sets, ", ")
	}
	cy += formatRemoveLabelsClause(removeLabels)
	cy += "\nRETURN 1 AS ok"
	return cy, params, nil
}

// cypherFor renders one mutation as (cypher, params).
func cypherFor(m projection.Mutation) (cypher string, params map[string]any, err error) {
	switch mut := m.(type) {
	case projection.NodeUpsert:
		var sets, removeLabels []string
		params, sets, removeLabels, err = prepareNodeUpsertParts(mut)
		if err != nil {
			return "", nil, err
		}
		cy := fmt.Sprintf(`OPTIONAL MATCH (t:%s {id: $tomb_id})
WITH coalesce(t.version, 0) AS tomb_v
WHERE tomb_v < $version
MERGE (n:%s {id: $id})
WITH n
WHERE coalesce(n.version, 0) <= $version`, tombstoneLabel, mut.Label)
		if len(sets) > 0 {
			cy += "\nSET " + strings.Join(sets, ", ")
		}
		cy += formatRemoveLabelsClause(removeLabels)
		return cy, params, nil

	case projection.EdgeUpsert:
		if !validIdent(mut.Rel) || !validIdent(mut.FromLabel) || !validIdent(mut.ToLabel) {
			return "", nil, fmt.Errorf("fabriq: invalid edge identifiers %q/%q/%q", mut.Rel, mut.FromLabel, mut.ToLabel)
		}
		// Gate on the FROM node (its NodeUpsert lands first in the same
		// event's batch) and sibling FK edge versions (ignoring reified edges
		// that carry .id); prune stale targets (including target-label changes)
		// before checking whether a deleted target node carries a tombstone so
		// FK updates never resurrect deleted nodes as v0 stubs.
		cy := fmt.Sprintf(`MATCH (from:%[1]s {id: $from_id})
WHERE coalesce(from.version, 0) <= $version
OPTIONAL MATCH (from)-[sib:%[2]s]->()
WHERE sib.id IS NULL
WITH from, max(coalesce(sib.version, 0)) AS max_sib
WHERE max_sib <= $version
OPTIONAL MATCH (from)-[stale:%[2]s]->(old)
WHERE (old.id <> $to_id OR NOT ($to_label IN labels(old))) AND stale.id IS NULL AND coalesce(stale.version, 0) <= $version
DELETE stale
WITH DISTINCT from
OPTIONAL MATCH (existing_to:%[3]s {id: $to_id})
OPTIONAL MATCH (tt:%[4]s {id: $to_tomb_id})
WITH from, existing_to, coalesce(tt.version, 0) AS to_tomb
WHERE existing_to IS NOT NULL OR to_tomb = 0
MERGE (to:%[3]s {id: $to_id})
MERGE (from)-[r:%[2]s]->(to)
SET r.version = $version`, mut.FromLabel, mut.Rel, mut.ToLabel, tombstoneLabel)
		return cy, map[string]any{
			"from_id":    mut.FromID,
			"to_id":      mut.ToID,
			"to_label":   mut.ToLabel,
			"version":    mut.Version,
			"to_tomb_id": nodeTombstoneID(mut.ToLabel, mut.ToID),
		}, nil

	case projection.NodeDelete:
		if !validIdent(mut.Label) {
			return "", nil, fmt.Errorf("fabriq: invalid graph label %q", mut.Label)
		}
		if mut.Version > 0 {
			cy := fmt.Sprintf(`MERGE (t:%s {id: $tomb_id})
WITH t
SET t.version = CASE WHEN coalesce(t.version, 0) < $version THEN $version ELSE t.version END
WITH t
MATCH (n:%s {id: $id})
WHERE coalesce(n.version, 0) <= $version
DETACH DELETE n`, tombstoneLabel, mut.Label)
			return cy, map[string]any{
				"id":      mut.ID,
				"version": mut.Version,
				"tomb_id": nodeTombstoneID(mut.Label, mut.ID),
			}, nil
		}
		cy := fmt.Sprintf(`MATCH (n:%s {id: $id})
DETACH DELETE n`, mut.Label)
		return cy, map[string]any{"id": mut.ID}, nil

	case projection.EdgeDelete:
		if !validIdent(mut.Rel) || !validIdent(mut.FromLabel) {
			return "", nil, fmt.Errorf("fabriq: invalid edge identifiers %q/%q", mut.Rel, mut.FromLabel)
		}
		cy := fmt.Sprintf(`MATCH (from:%s {id: $from_id})-[r:%s]->()
WHERE r.id IS NULL AND coalesce(from.version, 0) <= $version
DELETE r`, mut.FromLabel, mut.Rel)
		return cy, map[string]any{"from_id": mut.FromID, "version": mut.Version}, nil

	case projection.RelUpsert:
		if mut.ID == "" {
			return "", nil, fmt.Errorf("fabriq: rel upsert requires non-empty id")
		}
		if !validIdent(mut.Type) || !validIdent(mut.FromLabel) || !validIdent(mut.ToLabel) {
			return "", nil, fmt.Errorf("fabriq: invalid rel identifiers %q/%q/%q", mut.Type, mut.FromLabel, mut.ToLabel)
		}
		params = map[string]any{
			"rel_id":       mut.ID,
			"from_id":      mut.FromID,
			"to_id":        mut.ToID,
			"version":      mut.Version,
			"rel_type":     mut.Type,
			"from_label":   mut.FromLabel,
			"to_label":     mut.ToLabel,
			"tomb_id":      relTombstoneID(mut.Entity, mut.ID),
			"from_tomb_id": nodeTombstoneID(mut.FromLabel, mut.FromID),
			"to_tomb_id":   nodeTombstoneID(mut.ToLabel, mut.ToID),
		}
		keys := make([]string, 0, len(mut.Props))
		for k := range mut.Props {
			if validIdent(k) && k != "id" && k != "version" && k != "_entity" {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		sets := []string{"r.version = $version"}
		if mut.Entity != "" {
			params["entity"] = mut.Entity
			params["tomb_any_id"] = relTombstoneID("", mut.ID)
			sets = append(sets, "r._entity = $entity")
		}
		for _, k := range keys {
			if mut.Props[k] == nil {
				sets = append(sets, fmt.Sprintf("r.%s = null", k))
				continue
			}
			nv, nerr := normalizePropValue(mut.Props[k])
			if nerr != nil {
				return "", nil, fmt.Errorf("fabriq: rel property %q: %w", k, nerr)
			}
			params["p_"+k] = nv
			sets = append(sets, fmt.Sprintf("r.%s = $p_%s", k, k))
		}
		// Version-gate across tombstones and ANY existing relationship carrying
		// rel_id (scoped to the same _entity or legacy untagged edges) so a
		// stale replay cannot resurrect an older or deleted edge. Prune any
		// orphaned relationship sharing rel_id (including legacy untagged edges
		// being upgraded with _entity), and guard endpoint MERGEs so deleted
		// endpoints are never resurrected as v0 stubs.
		tombPrefix := fmt.Sprintf(`OPTIONAL MATCH (t:%s {id: $tomb_id})
WITH coalesce(t.version, 0) AS tomb_v`, tombstoneLabel)
		if mut.Entity != "" {
			tombPrefix = fmt.Sprintf(`OPTIONAL MATCH (t:%[1]s {id: $tomb_id})
OPTIONAL MATCH (ta:%[1]s {id: $tomb_any_id})
WITH CASE WHEN coalesce(t.version, 0) > coalesce(ta.version, 0) THEN coalesce(t.version, 0) ELSE coalesce(ta.version, 0) END AS tomb_v`, tombstoneLabel)
		}
		existingWhere := ""
		staleUpgradeFilter := ""
		staleEntityFilter := ""
		mergeProps := "{id: $rel_id}"
		if mut.Entity != "" {
			existingWhere = "\nWHERE existing._entity = $entity OR existing._entity IS NULL"
			staleUpgradeFilter = " OR stale._entity IS NULL"
			staleEntityFilter = " AND (stale._entity = $entity OR stale._entity IS NULL)"
			mergeProps = "{id: $rel_id, _entity: $entity}"
		}
		cy := fmt.Sprintf(`%[8]s
OPTIONAL MATCH ()-[existing {id: $rel_id}]->()%[5]s
WITH tomb_v, max(coalesce(existing.version, 0)) AS max_v
WHERE max_v <= $version AND tomb_v < $version
OPTIONAL MATCH (s)-[stale {id: $rel_id}]->(t)
WHERE (type(stale) <> $rel_type OR s.id <> $from_id OR t.id <> $to_id OR NOT ($from_label IN labels(s)) OR NOT ($to_label IN labels(t))%[10]s)%[6]s
DELETE stale
WITH DISTINCT tomb_v
OPTIONAL MATCH (existing_from:%[1]s {id: $from_id})
OPTIONAL MATCH (ft:%[9]s {id: $from_tomb_id})
OPTIONAL MATCH (existing_to:%[3]s {id: $to_id})
OPTIONAL MATCH (tt:%[9]s {id: $to_tomb_id})
WITH existing_from, existing_to, coalesce(ft.version, 0) AS from_tomb, coalesce(tt.version, 0) AS to_tomb
WHERE (existing_from IS NOT NULL OR from_tomb = 0) AND (existing_to IS NOT NULL OR to_tomb = 0)
MERGE (from:%[1]s {id: $from_id})
MERGE (to:%[3]s {id: $to_id})
MERGE (from)-[r:%[2]s %[7]s]->(to)
SET %[4]s`, mut.FromLabel, mut.Type, mut.ToLabel, strings.Join(sets, ", "), existingWhere, staleEntityFilter, mergeProps, tombPrefix, tombstoneLabel, staleUpgradeFilter)
		return cy, params, nil

	case projection.RelDelete:
		if mut.ID == "" {
			return "", nil, fmt.Errorf("fabriq: rel delete requires non-empty id")
		}
		fromPat := ""
		if mut.FromLabel != "" {
			if !validIdent(mut.FromLabel) {
				return "", nil, fmt.Errorf("fabriq: invalid rel delete from label %q", mut.FromLabel)
			}
			fromPat = ":" + mut.FromLabel
		}
		toPat := ""
		if mut.ToLabel != "" {
			if !validIdent(mut.ToLabel) {
				return "", nil, fmt.Errorf("fabriq: invalid rel delete to label %q", mut.ToLabel)
			}
			toPat = ":" + mut.ToLabel
		}
		params = map[string]any{"rel_id": mut.ID, "version": mut.Version}
		where := "coalesce(r.version, 0) <= $version"
		if mut.Entity != "" {
			params["entity"] = mut.Entity
			where += " AND (r._entity = $entity OR r._entity IS NULL)"
		}
		// Only record a global wildcard tombstone when Entity is set OR the
		// delete is completely unscoped (no FromLabel/ToLabel), so a narrowed
		// delete never poisons unrelated entities sharing the same rel id.
		writeTombstone := mut.Version > 0 && (mut.Entity != "" || (mut.FromLabel == "" && mut.ToLabel == ""))
		if writeTombstone {
			params["tomb_id"] = relTombstoneID(mut.Entity, mut.ID)
			cy := fmt.Sprintf(`MERGE (t:%s {id: $tomb_id})
WITH t
SET t.version = CASE WHEN coalesce(t.version, 0) < $version THEN $version ELSE t.version END
WITH t
MATCH (%s)-[r {id: $rel_id}]->(%s)
WHERE %s
DELETE r`, tombstoneLabel, fromPat, toPat, where)
			return cy, params, nil
		}
		cy := fmt.Sprintf(`MATCH (%s)-[r {id: $rel_id}]->(%s)
WHERE %s
DELETE r`, fromPat, toPat, where)
		return cy, params, nil

	default:
		return "", nil, fmt.Errorf("fabriq: mutation %T is not a graph mutation", m)
	}
}

func isScalarCypherValue(v any) bool {
	switch v.(type) {
	case bool, string,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return true
	default:
		return false
	}
}

// normalizePropValue converts non-scalar property values (maps, structs,
// timestamps, nested slices) into portable scalars or JSON strings so Cypher
// parameter serialization never rejects ColJSON fields.
func normalizePropValue(v any) (any, error) {
	if v == nil || isScalarCypherValue(v) {
		return v, nil
	}
	switch val := v.(type) {
	case []string, []int, []int64, []float64, []bool:
		return val, nil
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano), nil
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i, nil
		}
		if f, err := val.Float64(); err == nil {
			return f, nil
		}
		return val.String(), nil
	case []any:
		allScalar := true
		for _, item := range val {
			if item == nil || !isScalarCypherValue(item) {
				allScalar = false
				break
			}
		}
		if allScalar {
			return val, nil
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// cypherParams renders the FalkorDB "CYPHER k=v ..." parameter prefix.
// Values are serialized as Cypher literals (FalkorDB has no wire-level
// parameter binding); strings are quote-escaped, names validated.
func cypherParams(params map[string]any) (string, error) {
	if len(params) == 0 {
		return "", nil
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		if !validParam(k) {
			return "", fmt.Errorf("fabriq: invalid cypher parameter name %q", k)
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var sb strings.Builder
	sb.WriteString("CYPHER ")
	for _, k := range keys {
		lit, err := cypherLiteral(params[k])
		if err != nil {
			return "", fmt.Errorf("fabriq: parameter %q: %w", k, err)
		}
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteString(lit)
		sb.WriteByte(' ')
	}
	return sb.String(), nil
}

func cypherLiteral(v any) (string, error) {
	switch val := v.(type) {
	case nil:
		return "null", nil
	case string:
		return quoteCypherString(val), nil
	case time.Time:
		return quoteCypherString(val.UTC().Format(time.RFC3339Nano)), nil
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return fmt.Sprintf("%d", i), nil
		}
		if f, err := val.Float64(); err == nil {
			return formatCypherFloat(f)
		}
		return quoteCypherString(val.String()), nil
	case bool:
		if val {
			return "true", nil
		}
		return "false", nil
	case int:
		return fmt.Sprintf("%d", val), nil
	case int8:
		return fmt.Sprintf("%d", val), nil
	case int16:
		return fmt.Sprintf("%d", val), nil
	case int32:
		return fmt.Sprintf("%d", val), nil
	case int64:
		return fmt.Sprintf("%d", val), nil
	case uint:
		return fmt.Sprintf("%d", val), nil
	case uint8:
		return fmt.Sprintf("%d", val), nil
	case uint16:
		return fmt.Sprintf("%d", val), nil
	case uint32:
		return fmt.Sprintf("%d", val), nil
	case uint64:
		return fmt.Sprintf("%d", val), nil
	case float32:
		return formatCypherFloat(float64(val))
	case float64:
		return formatCypherFloat(val)
	case []string:
		parts := make([]string, len(val))
		for i, s := range val {
			parts[i] = quoteCypherString(s)
		}
		return "[" + strings.Join(parts, ", ") + "]", nil
	case []int:
		parts := make([]string, len(val))
		for i, n := range val {
			parts[i] = fmt.Sprintf("%d", n)
		}
		return "[" + strings.Join(parts, ", ") + "]", nil
	case []int64:
		parts := make([]string, len(val))
		for i, n := range val {
			parts[i] = fmt.Sprintf("%d", n)
		}
		return "[" + strings.Join(parts, ", ") + "]", nil
	case []float64:
		parts := make([]string, len(val))
		for i, f := range val {
			lit, ferr := formatCypherFloat(f)
			if ferr != nil {
				return "", ferr
			}
			parts[i] = lit
		}
		return "[" + strings.Join(parts, ", ") + "]", nil
	case []bool:
		parts := make([]string, len(val))
		for i, b := range val {
			if b {
				parts[i] = "true"
			} else {
				parts[i] = "false"
			}
		}
		return "[" + strings.Join(parts, ", ") + "]", nil
	case []any:
		parts := make([]string, len(val))
		for i, item := range val {
			lit, err := cypherLiteral(item)
			if err != nil {
				return "", err
			}
			parts[i] = lit
		}
		return "[" + strings.Join(parts, ", ") + "]", nil
	default:
		return "", fmt.Errorf("unsupported cypher literal type %T", v)
	}
}

func formatCypherFloat(f float64) (string, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "", fmt.Errorf("non-finite float %v is not a valid cypher literal", f)
	}
	if f == 0 {
		return "0", nil
	}
	return strconv.FormatFloat(f, 'g', -1, 64), nil
}

func quoteCypherString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	s = strings.ReplaceAll(s, "\x00", "")
	s = strings.ReplaceAll(s, "\r", `\r`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return "'" + s + "'"
}

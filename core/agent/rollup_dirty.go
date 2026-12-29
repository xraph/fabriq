package agent

import (
	"context"
	"fmt"
	"sort"
)

// RollupDirty incrementally recomputes only the L1 scope/cluster subtrees
// touched by dirtyL0IDs and then refreshes the L2 tenant root. Untouched L1
// nodes are never re-summarized and their L0 siblings are never fetched.
//
// When a custom (non-SimHash) Clusterer is configured, RollupDirty delegates
// to full Rollup because global cluster membership may depend on all L0 nodes.
func (d *Distiller) RollupDirty(ctx context.Context, dirtyL0IDs []string) (RollupReport, error) {
	var rep RollupReport
	dirtySet := dedupIDs(dirtyL0IDs)
	if len(dirtySet) == 0 {
		return rep, nil
	}
	if _, isSimHash := d.clusterer.(*SimHashClusterer); !isSimHash {
		return d.Rollup(ctx)
	}

	// 1. Load existing L1 nodes (O(scopes + clusters), << O(L0 rows)).
	l1s, err := d.listNodes(ctx, LevelScope)
	if err != nil {
		return rep, fmt.Errorf("agent: rollup dirty list L1: %w", err)
	}
	l1ByID := make(map[string]digestRow, len(l1s))
	for _, n := range l1s {
		l1ByID[n.ID] = n
	}

	// 2. Load current rows for the dirty L0 IDs (missing IDs were deleted).
	idx := make(map[string]digestRow, len(dirtySet))
	dirtyLive := make(map[string]digestRow, len(dirtySet))
	for id := range dirtySet {
		row, ok, gerr := d.getNode(ctx, id)
		if gerr != nil {
			return rep, fmt.Errorf("agent: rollup dirty get L0 %s: %w", id, gerr)
		}
		if ok {
			idx[id] = row
			dirtyLive[id] = row
		}
	}

	// 3. Identify affected scope & cluster L1 IDs from BOTH current dirty
	//    ParentIDs and prior L1 ChildIDs (catching scope moves and deletions).
	//    Track whether a dirty L0 might trigger a brand-new cluster crossing
	//    NoiseFloor (or multi-probe membership).
	affectedScopes := make(map[string]bool)
	affectedClusters := make(map[string]bool)
	needClusterDiscovery := d.cfg.ProbeRadius > 0
	for _, row := range dirtyLive {
		for _, pid := range row.ParentIDs {
			if isScopeID(pid) {
				affectedScopes[pid] = true
			} else if isClusterID(pid) && !isIntermediateID(pid) {
				affectedClusters[pid] = true
			}
		}
		cid := ClusterID(ClusterPrefix(parseSemOrZero(row.SemHash), d.cfg.ClusterBits), d.cfg.ClusterBits)
		if _, exists := l1ByID[cid]; exists {
			if eerr := d.ensureParent(ctx, row.ID, cid); eerr != nil {
				return rep, fmt.Errorf("agent: rollup dirty link cluster %s: %w", cid, eerr)
			}
			row.ParentIDs = appendUnique(row.ParentIDs, cid)
			dirtyLive[row.ID] = row
			idx[row.ID] = row
			affectedClusters[cid] = true
		} else {
			needClusterDiscovery = true
		}
	}
	for _, n := range l1s {
		if isIntermediateID(n.ID) {
			continue
		}
		if isScopeID(n.ID) && len(n.ChildIDs) == 0 {
			affectedScopes[n.ID] = true
			continue
		}
		if isClusterID(n.ID) && !NoiseFloorMet(len(n.ChildIDs), d.cfg.NoiseFloor) {
			affectedClusters[n.ID] = true
			continue
		}
		for _, cid := range n.ChildIDs {
			if dirtySet[cid] {
				if isScopeID(n.ID) {
					affectedScopes[n.ID] = true
				} else if isClusterID(n.ID) {
					affectedClusters[n.ID] = true
				}
				break
			}
		}
	}

	// 4. Compute exact live member lists ONLY for affected scopes/clusters.
	scopeMembers := make(map[string][]string, len(affectedScopes))
	clusterMembers := make(map[string][]string, len(affectedClusters))

	loadSibling := func(id string) (digestRow, bool, error) {
		if row, ok := idx[id]; ok {
			return row, true, nil
		}
		row, ok, gerr := d.getNode(ctx, id)
		if gerr != nil {
			return digestRow{}, false, gerr
		}
		if ok {
			idx[id] = row
		}
		return row, ok, nil
	}

	for sid := range affectedScopes {
		memberSet := make(map[string]bool)
		if existing, ok := l1ByID[sid]; ok {
			for _, cid := range existing.ChildIDs {
				row, found, lerr := loadSibling(cid)
				if lerr != nil {
					return rep, lerr
				}
				if found && containsString(row.ParentIDs, sid) {
					memberSet[cid] = true
				}
			}
		}
		for id, row := range dirtyLive {
			if containsString(row.ParentIDs, sid) {
				memberSet[id] = true
			}
		}
		scopeMembers[sid] = sortedMapKeys(memberSet)
	}

	for cid := range affectedClusters {
		memberSet := make(map[string]bool)
		if existing, ok := l1ByID[cid]; ok {
			for _, mid := range existing.ChildIDs {
				row, found, lerr := loadSibling(mid)
				if lerr != nil {
					return rep, lerr
				}
				if found && containsString(row.ParentIDs, cid) {
					memberSet[mid] = true
				}
			}
		}
		for id, row := range dirtyLive {
			if containsString(row.ParentIDs, cid) {
				memberSet[id] = true
			}
		}
		clusterMembers[cid] = sortedMapKeys(memberSet)
	}

	// 4b. Cluster-birth discovery (metadata-only, zero CAS reads) when a dirty
	//     L0's primary bucket is not yet materialized or multi-probe is active.
	if needClusterDiscovery && len(dirtyLive) > 0 {
		l0s, lerr := d.listNodes(ctx, LevelEntity)
		if lerr != nil {
			return rep, fmt.Errorf("agent: rollup dirty list L0 for cluster discovery: %w", lerr)
		}
		inputs := make([]ClusterInput, 0, len(l0s))
		for _, n := range l0s {
			idx[n.ID] = n
			inputs = append(inputs, ClusterInput{ID: n.ID, SemHash: parseSemOrZero(n.SemHash)})
		}
		clusters, cerr := d.clusterer.Cluster(ctx, inputs, d.cfg.NoiseFloor)
		if cerr != nil {
			return rep, fmt.Errorf("agent: rollup dirty cluster: %w", cerr)
		}
		for _, cl := range clusters {
			_, existed := l1ByID[cl.ID]
			touchesDirty := false
			for _, mid := range cl.Members {
				if _, ok := dirtyLive[mid]; ok {
					touchesDirty = true
					break
				}
			}
			if existed && !touchesDirty {
				continue
			}
			for _, mid := range cl.Members {
				if eerr := d.ensureParent(ctx, mid, cl.ID); eerr != nil {
					return rep, fmt.Errorf("agent: rollup dirty link cluster %s: %w", cl.ID, eerr)
				}
			}
			affectedClusters[cl.ID] = true
			clusterMembers[cl.ID] = cl.Members
		}
	}

	// 5. Recompute affected scope nodes (or GC if empty).
	built := make(map[string]bool)
	liveL1 := make(map[string]digestRow, len(l1ByID))
	for id, n := range l1ByID {
		liveL1[id] = n
	}

	for sid, members := range scopeMembers {
		if len(members) == 0 {
			if derr := d.deleteNode(ctx, sid); derr != nil {
				return rep, fmt.Errorf("agent: rollup dirty collapse scope %s: %w", sid, derr)
			}
			delete(liveL1, sid)
			continue
		}
		name, val := parseScopeID(sid)
		rolled, scErr := d.rollupGroup(ctx, persistArgs{
			id: sid, level: LevelScope, kind: KindScopeNode,
			scopeName: name, scopeID: val,
			parents: []string{TenantRootID()},
		}, idx, members, d.cfg.ClusterBits, built)
		if scErr != nil {
			return rep, scErr
		}
		if rolled {
			rep.ScopeNodes++
		} else {
			rep.ShortCircuits++
		}
		if row, ok, gerr := d.getNode(ctx, sid); gerr == nil && ok {
			liveL1[sid] = row
		}
	}

	// 6. Recompute affected cluster nodes (or GC if below noise floor).
	for cid, members := range clusterMembers {
		if !NoiseFloorMet(len(members), d.cfg.NoiseFloor) {
			for _, mid := range members {
				if rerr := d.removeParent(ctx, mid, cid); rerr != nil {
					return rep, fmt.Errorf("agent: rollup dirty unlink cluster %s: %w", cid, rerr)
				}
			}
			if derr := d.deleteNode(ctx, cid); derr != nil {
				return rep, fmt.Errorf("agent: rollup dirty collapse cluster %s: %w", cid, derr)
			}
			delete(liveL1, cid)
			continue
		}
		rolled, cErr := d.rollupGroup(ctx, persistArgs{
			id: cid, level: LevelScope, kind: KindClusterNode,
			parents: []string{TenantRootID()},
		}, idx, members, d.cfg.ClusterBits, built)
		if cErr != nil {
			return rep, cErr
		}
		if rolled {
			rep.ClusterNodes++
		} else {
			rep.ShortCircuits++
		}
		if row, ok, gerr := d.getNode(ctx, cid); gerr == nil && ok {
			liveL1[cid] = row
		}
	}

	// 7. Sync newly split adaptive-depth intermediates into liveL1 and GC any
	//    orphaned intermediate nodes beneath affected parents.
	for subID := range built {
		if row, ok := idx[subID]; ok {
			liveL1[subID] = row
		} else if row, ok, gerr := d.getNode(ctx, subID); gerr == nil && ok {
			idx[subID] = row
			liveL1[subID] = row
		}
	}
	for id, n := range liveL1 {
		if !isIntermediateID(id) {
			continue
		}
		if affectedParent(id, affectedScopes, affectedClusters) && !built[id] {
			if derr := d.deleteNode(ctx, id); derr != nil {
				return rep, fmt.Errorf("agent: rollup dirty collapse intermediate %s: %w", id, derr)
			}
			if d.obs != nil {
				d.obs.GCed()
			}
			delete(liveL1, id)
			continue
		}
		idx[id] = n
	}

	// 8. Refresh tenant root over all surviving L1 nodes (mirrors Rollup).
	survivorIDs := make([]string, 0, len(liveL1))
	for id, n := range liveL1 {
		idx[id] = n
		survivorIDs = append(survivorIDs, id)
	}
	sort.Strings(survivorIDs)

	if len(survivorIDs) == 0 && len(dirtyLive) == 0 {
		remainingL0, lerr := d.listNodes(ctx, LevelEntity)
		if lerr != nil {
			return rep, lerr
		}
		if len(remainingL0) == 0 {
			if derr := d.deleteNode(ctx, TenantRootID()); derr != nil {
				return rep, derr
			}
			return rep, nil
		}
	}

	rolled, rerr := d.rollupGroup(ctx, persistArgs{
		id: TenantRootID(), level: LevelTenant, kind: KindTenantNode,
	}, idx, survivorIDs, d.cfg.ClusterBits, built)
	if rerr != nil {
		return rep, rerr
	}
	if rolled {
		rep.TenantRolled = true
	} else if len(survivorIDs) > 0 {
		rep.ShortCircuits++
	}
	return rep, nil
}

func dedupIDs(ids []string) map[string]bool {
	out := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id != "" {
			out[id] = true
		}
	}
	return out
}

func containsString(ss []string, target string) bool {
	for _, s := range ss {
		if s == target {
			return true
		}
	}
	return false
}

func appendUnique(ss []string, v string) []string {
	if containsString(ss, v) {
		return ss
	}
	return append(ss, v)
}

func sortedMapKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func affectedParent(intermediateID string, scopes, clusters map[string]bool) bool {
	for sid := range scopes {
		if len(intermediateID) > len(sid) && intermediateID[:len(sid)] == sid && intermediateID[len(sid)] == '#' {
			return true
		}
	}
	for cid := range clusters {
		if len(intermediateID) > len(cid) && intermediateID[:len(cid)] == cid && intermediateID[len(cid)] == '#' {
			return true
		}
	}
	return false
}

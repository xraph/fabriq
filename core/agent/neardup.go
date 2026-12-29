package agent

import (
	"context"
	"sync"
)

// maxNearDupEntriesPerBucket bounds in-memory near-dup state per (tenant, entity).
const maxNearDupEntriesPerBucket = 1024

type nearDupKey struct {
	tenantID string
	entity   string
}

type nearDupEntry struct {
	semHash     uint64
	nodeID      string
	summaryHash string
}

// nearDupIndex is a concurrency-safe, strictly tenant-partitioned bounded index
// of guarded source-text SemHashes for optional near-duplicate L0 collapse.
type nearDupIndex struct {
	mu      sync.RWMutex
	buckets map[nearDupKey][]nearDupEntry
}

func newNearDupIndex() *nearDupIndex {
	return &nearDupIndex{buckets: make(map[nearDupKey][]nearDupEntry)}
}

func (idx *nearDupIndex) find(tenantID, entity string, sem uint64, maxBits int) (nearDupEntry, bool) {
	if idx == nil || tenantID == "" || entity == "" || maxBits < 0 {
		return nearDupEntry{}, false
	}
	k := nearDupKey{tenantID: tenantID, entity: entity}
	idx.mu.RLock()
	entries := idx.buckets[k]
	var best nearDupEntry
	bestDist := maxBits + 1
	found := false
	for _, e := range entries {
		if e.summaryHash == "" {
			continue
		}
		dist := HammingDistance(sem, e.semHash)
		if dist <= maxBits && dist < bestDist {
			best = e
			bestDist = dist
			found = true
		}
	}
	idx.mu.RUnlock()
	return best, found
}

func (idx *nearDupIndex) record(tenantID, entity, nodeID, summaryHash string, sem uint64) {
	if idx == nil || tenantID == "" || entity == "" || summaryHash == "" {
		return
	}
	k := nearDupKey{tenantID: tenantID, entity: entity}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	entries := idx.buckets[k]
	// Update in place if node already tracked.
	for i := range entries {
		if entries[i].nodeID == nodeID {
			entries[i] = nearDupEntry{semHash: sem, nodeID: nodeID, summaryHash: summaryHash}
			idx.buckets[k] = entries
			return
		}
	}
	if len(entries) >= maxNearDupEntriesPerBucket {
		copy(entries, entries[1:])
		entries[len(entries)-1] = nearDupEntry{semHash: sem, nodeID: nodeID, summaryHash: summaryHash}
	} else {
		entries = append(entries, nearDupEntry{semHash: sem, nodeID: nodeID, summaryHash: summaryHash})
	}
	idx.buckets[k] = entries
}

func (idx *nearDupIndex) remove(tenantID, entity, nodeID string) {
	if idx == nil || tenantID == "" || entity == "" || nodeID == "" {
		return
	}
	k := nearDupKey{tenantID: tenantID, entity: entity}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	entries := idx.buckets[k]
	out := entries[:0]
	for _, e := range entries {
		if e.nodeID != nodeID {
			out = append(out, e)
		}
	}
	if len(out) == 0 {
		delete(idx.buckets, k)
		return
	}
	idx.buckets[k] = out
}

// tryNearDupReuse embeds ONLY the already-guarded text (gi.Text) to check for
// a tenant-local near-duplicate L0 donor. On hit, it returns a donor summary
// text, summary hash, optional vector, and the computed guarded source SemHash.
func (d *Distiller) tryNearDupReuse(ctx context.Context, entity, guardedText string, fetchDonorVector bool) (donorSummary, donorHash string, donorVec []float32, srcSem uint64, hit bool) {
	if d.cfg.NearDupHammingBits <= 0 {
		return "", "", nil, 0, false
	}
	tid := tenantOf(ctx)
	if tid == "" {
		return "", "", nil, 0, false
	}
	vecs, eerr := embedTexts(ctx, d.emb, []string{guardedText})
	if eerr != nil || len(vecs) != 1 {
		return "", "", nil, 0, false
	}
	srcSem = SemHash(vecs[0], d.planes)
	entry, ok := d.nearDup.find(tid, entity, srcSem, d.cfg.NearDupHammingBits)
	if !ok {
		return "", "", nil, srcSem, false
	}
	text, rerr := d.retrieveSummary(ctx, entry.summaryHash)
	if rerr != nil || text == "" {
		return "", "", nil, srcSem, false
	}
	var vec []float32
	if fetchDonorVector {
		if dv, verr := d.fab.Vector().Get(ctx, DigestEntity, entry.nodeID); verr == nil {
			vec = dv
		}
	}
	if d.obs != nil {
		d.obs.Deduped()
	}
	return text, entry.summaryHash, vec, srcSem, true
}

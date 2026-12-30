package falkordb_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/adapters/falkordb"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/internal/enginetest"
)

type recordedCmd struct {
	cmd   string
	graph string
	query string
}

type mockFalkorServer struct {
	addr string
	mu   sync.Mutex
	cmds []recordedCmd
	// handler returns a RESP reply string for a GRAPH.* command.
	handler func(cmd, graph, query string) string
}

func startMockFalkor(t *testing.T, handler func(cmd, graph, query string) string) *mockFalkorServer {
	t.Helper()
	srv := &mockFalkorServer{handler: handler}
	srv.addr = enginetest.Listen(t, func(conn net.Conn) {
		r := bufio.NewReader(conn)
		for {
			args := enginetest.ReadCommand(r)
			if len(args) == 0 {
				return
			}
			verb := strings.ToUpper(args[0])
			var reply string
			switch verb {
			case "HELLO":
				reply = "-ERR unknown command\r\n"
			case "CLIENT":
				reply = "+OK\r\n"
			case "PING":
				reply = "+PONG\r\n"
			case "GRAPH.QUERY", "GRAPH.RO_QUERY":
				graph, q := "", ""
				if len(args) >= 2 {
					graph = args[1]
				}
				if len(args) >= 3 {
					q = args[2]
				}
				srv.mu.Lock()
				srv.cmds = append(srv.cmds, recordedCmd{cmd: verb, graph: graph, query: q})
				srv.mu.Unlock()
				if srv.handler != nil {
					reply = srv.handler(verb, graph, q)
				} else {
					reply = "*1\r\n*0\r\n"
				}
			case "GRAPH.DELETE":
				graph := ""
				if len(args) >= 2 {
					graph = args[1]
				}
				srv.mu.Lock()
				srv.cmds = append(srv.cmds, recordedCmd{cmd: verb, graph: graph})
				srv.mu.Unlock()
				reply = "+OK\r\n"
			default:
				reply = "-ERR unknown command\r\n"
			}
			if _, err := io.WriteString(conn, reply); err != nil {
				return
			}
		}
	})
	return srv
}

func (s *mockFalkorServer) snapshot() []recordedCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedCmd(nil), s.cmds...)
}

func (s *mockFalkorServer) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmds = nil
}

func encodeRESPTable(cols []string, rows [][]string) string {
	var sb strings.Builder
	sb.WriteString("*3\r\n")
	fmt.Fprintf(&sb, "*%d\r\n", len(cols))
	for _, c := range cols {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(c), c)
	}
	fmt.Fprintf(&sb, "*%d\r\n", len(rows))
	for _, row := range rows {
		fmt.Fprintf(&sb, "*%d\r\n", len(row))
		for _, cell := range row {
			fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(cell), cell)
		}
	}
	sb.WriteString("*0\r\n")
	return sb.String()
}

type fkTestEdge struct {
	grove.BaseModel `grove:"table:fk_edges"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	Type            string `grove:"type,notnull"`
	SourceID        string `grove:"source_id,notnull"`
	TargetID        string `grove:"target_id,notnull"`
}

type fkTestEdgeB struct {
	grove.BaseModel `grove:"table:fk_edges_b"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	Type            string `grove:"type,notnull"`
	SourceID        string `grove:"source_id,notnull"`
	TargetID        string `grove:"target_id,notnull"`
}

func TestFalkor_AutoIndexOnceAndDropResets(t *testing.T) {
	srv := startMockFalkor(t, func(_, _, q string) string {
		if strings.HasPrefix(q, "CREATE INDEX") {
			return "-ERR Attribute 'id' is already indexed\r\n"
		}
		return "*1\r\n*0\r\n"
	})
	ctx, err := tenant.WithTenant(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	a, err := falkordb.Open(ctx, falkordb.Config{Addr: srv.addr}, registry.New(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	muts := []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "P1"}, Version: 1},
		projection.NodeUpsert{Label: "Asset", ID: "A2", Props: map[string]any{"name": "P2"}, Version: 1},
	}
	if err := a.ApplyMutations(ctx, "tenant_acme", muts); err != nil {
		t.Fatalf("first ApplyMutations: %v", err)
	}
	cmds1 := srv.snapshot()
	var idxCount int
	for _, c := range cmds1 {
		if strings.Contains(c.query, "CREATE INDEX") {
			idxCount++
		}
	}
	if idxCount != 3 {
		t.Fatalf("expected 3 CREATE INDEX statements (Asset id + scope_id, _FabriqTombstone id), got %d: %+v", idxCount, cmds1)
	}

	// Second ApplyMutations for the same target/label must NOT re-issue CREATE INDEX.
	srv.reset()
	if err := a.ApplyMutations(ctx, "tenant_acme", muts); err != nil {
		t.Fatalf("second ApplyMutations: %v", err)
	}
	for _, c := range srv.snapshot() {
		if strings.Contains(c.query, "CREATE INDEX") {
			t.Fatalf("unexpected repeated CREATE INDEX: %+v", c)
		}
	}

	// After DropTarget, indexes must be re-provisioned on next write.
	if err := a.DropTarget(ctx, "tenant_acme"); err != nil {
		t.Fatal(err)
	}
	srv.reset()
	if err := a.ApplyMutations(ctx, "tenant_acme", muts[:1]); err != nil {
		t.Fatal(err)
	}
	idxCount = 0
	for _, c := range srv.snapshot() {
		if strings.Contains(c.query, "CREATE INDEX") {
			idxCount++
		}
	}
	if idxCount != 3 {
		t.Fatalf("expected 3 CREATE INDEX statements after DropTarget, got %d", idxCount)
	}
}

func TestFalkor_ReplaceExtraLabels(t *testing.T) {
	srv := startMockFalkor(t, func(cmd, _, q string) string {
		if cmd == "GRAPH.RO_QUERY" && strings.Contains(q, "labels(n)") {
			return encodeRESPTable([]string{"labels"}, [][]string{{"[Asset Pump OldTag]"}})
		}
		return "*1\r\n*0\r\n"
	})
	ctx, _ := tenant.WithTenant(context.Background(), "acme")
	a, err := falkordb.Open(ctx, falkordb.Config{Addr: srv.addr}, registry.New(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	if err := a.ApplyMutations(ctx, "tenant_acme", []projection.Mutation{
		projection.NodeUpsert{
			Label: "Asset", ExtraLabels: []string{"Valve"}, ReplaceExtraLabels: true,
			ID: "A1", Props: map[string]any{"name": "V"}, Version: 2,
		},
	}); err != nil {
		t.Fatal(err)
	}
	var sawRemove bool
	for _, c := range srv.snapshot() {
		if c.cmd == "GRAPH.QUERY" && strings.Contains(c.query, "REMOVE n:OldTag, n:Pump") {
			sawRemove = true
		}
	}
	if !sawRemove {
		t.Fatalf("expected REMOVE n:OldTag, n:Pump; cmds=%+v", srv.snapshot())
	}
}

func TestFalkor_AggregateVersions_ReifiedEdgesAndCollisions(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name: "edge_a", Kind: registry.KindAggregate, Model: (*fkTestEdge)(nil),
		GraphEdge: &registry.GraphEdgeSpec{
			TypeField: "type", SourceField: "source_id", TargetField: "target_id",
			SourceLabel: "Node", TargetLabel: "Node",
		},
	})
	reg.MustRegister(registry.EntitySpec{
		Name: "edge_b", Kind: registry.KindAggregate, Model: (*fkTestEdgeB)(nil),
		GraphEdge: &registry.GraphEdgeSpec{
			TypeField: "type", SourceField: "source_id", TargetField: "target_id",
			SourceLabel: "Node", TargetLabel: "Node",
		},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}

	var lastQuery string
	srv := startMockFalkor(t, func(_, _, q string) string {
		lastQuery = q
		return encodeRESPTable([]string{"id", "version"}, [][]string{{"E1", "3"}})
	})
	ctx := context.Background()
	a, err := falkordb.Open(ctx, falkordb.Config{Addr: srv.addr}, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	ent, _ := reg.Get("edge_a")
	versions, err := a.AggregateVersions(ctx, "acme", ent)
	if err != nil {
		t.Fatal(err)
	}
	if versions["E1"] != 3 {
		t.Fatalf("versions = %v, want E1:3", versions)
	}
	// Because edge_a and edge_b share (Node, Node), query must strictly filter r._entity = $entity.
	if !strings.Contains(lastQuery, "r._entity = $entity") || strings.Contains(lastQuery, "r._entity IS NULL") {
		t.Fatalf("colliding GraphEdge reconciler query must strictly filter _entity: %q", lastQuery)
	}
}

func TestFalkor_QueryScansStructSlice(t *testing.T) {
	srv := startMockFalkor(t, func(cmd, _, _ string) string {
		if cmd == "GRAPH.RO_QUERY" {
			return encodeRESPTable([]string{"id", "name"}, [][]string{{"A1", "Pump"}})
		}
		return "*1\r\n*0\r\n"
	})
	ctx, _ := tenant.WithTenant(context.Background(), "acme")
	a, err := falkordb.Open(ctx, falkordb.Config{Addr: srv.addr}, registry.New(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	type row struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	var out []row
	if err := a.Query(ctx, "MATCH (a:Asset) RETURN a.id AS id, a.name AS name", nil, &out); err != nil {
		t.Fatalf("Query into struct slice failed: %v", err)
	}
	if len(out) != 1 || out[0].ID != "A1" || out[0].Name != "Pump" {
		t.Fatalf("out = %+v", out)
	}
}

func TestFalkor_ReplaceExtraLabels_CASRetriesOnConcurrentModification(t *testing.T) {
	var roCalls, casWrites int
	srv := startMockFalkor(t, func(cmd, _, q string) string {
		if strings.HasPrefix(q, "CREATE INDEX") {
			return "*1\r\n*0\r\n"
		}
		if cmd == "GRAPH.RO_QUERY" && strings.Contains(q, "labels(n)") {
			roCalls++
			if roCalls == 1 {
				return encodeRESPTable([]string{"labels", "ver"}, [][]string{{"[Asset Pump]", "1"}})
			}
			return encodeRESPTable([]string{"labels", "ver"}, [][]string{{"[Asset Pump ConcurrentTag]", "1"}})
		}
		if cmd == "GRAPH.RO_QUERY" && strings.Contains(q, "_FabriqTombstone") {
			return encodeRESPTable([]string{"tomb_v"}, [][]string{{"0"}})
		}
		if cmd == "GRAPH.QUERY" && strings.Contains(q, "RETURN 1 AS ok") {
			casWrites++
			if casWrites == 1 {
				// Simulate concurrent modification causing CAS predicate to match 0 rows.
				return encodeRESPTable([]string{"ok"}, nil)
			}
			return encodeRESPTable([]string{"ok"}, [][]string{{"1"}})
		}
		return "*1\r\n*0\r\n"
	})
	ctx, _ := tenant.WithTenant(context.Background(), "acme")
	a, err := falkordb.Open(ctx, falkordb.Config{Addr: srv.addr}, registry.New(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	if err := a.ApplyMutations(ctx, "tenant_acme", []projection.Mutation{
		projection.NodeUpsert{
			Label: "Asset", ExtraLabels: []string{"Valve"}, ReplaceExtraLabels: true,
			ID: "A1", Props: map[string]any{"name": "V"}, Version: 2,
		},
	}); err != nil {
		t.Fatalf("ApplyMutations failed: %v", err)
	}
	if roCalls != 2 || casWrites != 2 {
		t.Fatalf("expected CAS retry (roCalls=2, casWrites=2), got roCalls=%d casWrites=%d", roCalls, casWrites)
	}
	var sawConcurrentRemove bool
	for _, c := range srv.snapshot() {
		if c.cmd == "GRAPH.QUERY" &&
			strings.Contains(c.query, "expected_version=1") &&
			strings.Contains(c.query, "REMOVE n:ConcurrentTag, n:Pump") {
			sawConcurrentRemove = true
		}
	}
	if !sawConcurrentRemove {
		t.Fatalf("retried CAS query missing expected_version=1 and REMOVE n:ConcurrentTag, n:Pump; cmds=%+v", srv.snapshot())
	}
}

func TestFalkor_ReplaceExtraLabels_SkipsWhenObservedVersionNewer(t *testing.T) {
	var writes int
	srv := startMockFalkor(t, func(cmd, _, q string) string {
		if strings.HasPrefix(q, "CREATE INDEX") {
			return "*1\r\n*0\r\n"
		}
		if cmd == "GRAPH.RO_QUERY" && strings.Contains(q, "labels(n)") {
			return encodeRESPTable([]string{"labels", "ver"}, [][]string{{"[Asset Pump]", "5"}})
		}
		if cmd == "GRAPH.QUERY" {
			writes++
		}
		return "*1\r\n*0\r\n"
	})
	ctx, _ := tenant.WithTenant(context.Background(), "acme")
	a, err := falkordb.Open(ctx, falkordb.Config{Addr: srv.addr}, registry.New(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()

	if err := a.ApplyMutations(ctx, "tenant_acme", []projection.Mutation{
		projection.NodeUpsert{
			Label: "Asset", ExtraLabels: []string{"Valve"}, ReplaceExtraLabels: true,
			ID: "A1", Props: map[string]any{"name": "Stale"}, Version: 3,
		},
	}); err != nil {
		t.Fatalf("ApplyMutations failed: %v", err)
	}
	if writes != 0 {
		t.Fatalf("expected 0 writes when observed ver=5 > incoming ver=3, got %d: %+v", writes, srv.snapshot())
	}
}

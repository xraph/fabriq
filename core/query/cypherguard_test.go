package query_test

import (
	"testing"

	"github.com/xraph/fabriq/core/query"
)

func TestValidateReadOnlyCypher(t *testing.T) {
	allowed := []string{
		"MATCH (n:Asset {id: $id}) RETURN n.id",
		"MATCH (a:Asset) WHERE a.note = 'CREATE SET DELETE' RETURN a.created_at SKIP 5",
		`MATCH (a:Asset) WHERE a.note = "MERGE REMOVE" RETURN a.id`,
		"MATCH (a:Asset) RETURN a.offset_ms AS offset_val, a.set_name AS s",
		"MATCH (a:Asset) WHERE a.name = 'it\\'s CREATE' RETURN a.id",
		"MATCH (a:Asset) WHERE a.name = 'CREATE''DROP' RETURN a.id",
		"MATCH (`create`:Asset) RETURN `create`.id",
		"// CREATE is in a comment\nMATCH (n) RETURN n.id",
		"/* SET n.x = 1 */ MATCH (n) RETURN n.id",
		"MATCH (n) RETURN n.id LIMIT 10",
		"MATCH (n) RETURN n.id; ", // trailing semicolon rejected or allowed? Let's reject semicolons to block multi-statement!
	}
	// Trailing semicolon must be rejected as multi-statement guard.
	allowed = allowed[:len(allowed)-1]
	for _, cy := range allowed {
		if err := query.ValidateReadOnlyCypher(cy); err != nil {
			t.Errorf("ValidateReadOnlyCypher(%q) unexpected error: %v", cy, err)
		}
	}

	rejected := []string{
		"CREATE (n:Asset {id: 'x'})",
		"MATCH (n) SET n.x = 1",
		"MATCH (n) DELETE n",
		"MATCH (n) DETACH DELETE n",
		"MERGE (n:Asset {id: 'x'})",
		"MATCH (n) REMOVE n.x",
		"DROP INDEX ON :Asset(id)",
		"CALL db.labels()",
		"FOREACH (x IN [1] | CREATE (n))",
		"LOAD CSV FROM 'file:///etc/passwd' AS line RETURN line",
		"MATCH (n) /* trick */ SET n.x = 1",
		"MATCH (n) RETURN n.id; CREATE (m:X)",
		"MATCH (n) RETURN n.id;",
		"MATCH (n) WHERE n.x = 1 /* unclosed",
		"MATCH (n) WHERE n.x = 'unclosed",
	}
	for _, cy := range rejected {
		if err := query.ValidateReadOnlyCypher(cy); err == nil {
			t.Errorf("ValidateReadOnlyCypher(%q) = nil, want error", cy)
		}
	}
}

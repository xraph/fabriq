// core/agent/cypherguard.go
package agent

import (
	"fmt"

	"github.com/xraph/fabriq/core/query"
)

// readOnlyCypher delegates to query.ValidateReadOnlyCypher so the agent tool
// and admin playground share a single read-only Cypher guard.
func readOnlyCypher(cypher string) error {
	if err := query.ValidateReadOnlyCypher(cypher); err != nil {
		return fmt.Errorf("agent: graph_traverse is read-only: %w", err)
	}
	return nil
}

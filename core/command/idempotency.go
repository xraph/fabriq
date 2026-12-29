package command

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/xraph/fabriq/core/fabriqerr"
)

// IdempotencyRecord stores the committed outcome of a command executed under
// a tenant-scoped IdempotencyKey.
type IdempotencyRecord struct {
	Key         string
	PayloadHash string
	Result      Result
}

// IdempotencyTx is an optional Tx capability that deduplicates commands
// atomically inside the write transaction.
type IdempotencyTx interface {
	LookupIdempotency(ctx context.Context, key string) (IdempotencyRecord, bool, error)
	RecordIdempotency(ctx context.Context, rec IdempotencyRecord) error
}

// IdempotencyConflictError is returned when an IdempotencyKey is reused within
// the same tenant for a command with a different payload hash. It matches
// fabriqerr.ErrConflict via errors.Is.
type IdempotencyConflictError struct {
	Key          string
	ExistingHash string
	IncomingHash string
}

func (e *IdempotencyConflictError) Error() string {
	return fmt.Sprintf("fabriq: idempotency key %q reused with different payload", e.Key)
}

// Is makes errors.Is(err, fabriqerr.ErrConflict) match.
func (e *IdempotencyConflictError) Is(target error) bool {
	return target == fabriqerr.ErrConflict
}

type hashInput struct {
	Entity          string         `json:"entity"`
	Op              string         `json:"op"`
	AggID           string         `json:"agg_id"`
	ExpectedVersion *int64         `json:"expected_version,omitempty"`
	Values          map[string]any `json:"values,omitempty"`
	Patch           map[string]any `json:"patch,omitempty"`
}

// commandPayloadHash returns a deterministic SHA-256 hex digest over the
// caller-supplied command intent. It intentionally uses p.cmd.AggID rather than
// the generated p.aggID so retries of OpCreate with an empty AggID match.
func commandPayloadHash(p *preparedCommand) (string, error) {
	raw, err := json.Marshal(hashInput{
		Entity:          p.cmd.Entity,
		Op:              opName(p.cmd.Op),
		AggID:           p.cmd.AggID,
		ExpectedVersion: p.cmd.ExpectedVersion,
		Values:          p.vals,
		Patch:           p.patch,
	})
	if err != nil {
		return "", fmt.Errorf("fabriq: hash idempotency payload for %s: %w", p.cmd.Entity, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// checkIdempotency looks up p.cmd.IdempotencyKey when set. It returns a non-nil
// IdempotencyTx when the caller must record the outcome after applying, hit=true
// when a matching cached Result should be returned immediately, or an
// IdempotencyConflictError on payload hash mismatch.
func checkIdempotency(ctx context.Context, tx Tx, p *preparedCommand) (IdempotencyTx, Result, bool, error) {
	if p.cmd.IdempotencyKey == "" {
		return nil, Result{}, false, nil
	}
	idem, ok := tx.(IdempotencyTx)
	if !ok {
		return nil, Result{}, false, fmt.Errorf("fabriq: store tx does not support IdempotencyKey: %w", fabriqerr.ErrStoreNotConfigured)
	}
	rec, found, lerr := idem.LookupIdempotency(ctx, p.cmd.IdempotencyKey)
	if lerr != nil {
		return nil, Result{}, false, lerr
	}
	if !found {
		return idem, Result{}, false, nil
	}
	if rec.PayloadHash != p.payloadHash {
		return nil, Result{}, false, &IdempotencyConflictError{
			Key:          p.cmd.IdempotencyKey,
			ExistingHash: rec.PayloadHash,
			IncomingHash: p.payloadHash,
		}
	}
	return nil, rec.Result, true, nil
}

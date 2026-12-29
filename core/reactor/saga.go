package reactor

import (
	"context"
	"fmt"
	"strings"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
)

// CommandExecutor is the narrow subset of *command.Executor used by CommandStep.
type CommandExecutor interface {
	Exec(ctx context.Context, cmd command.Command) (command.Result, error)
}

// SagaStep is one forward action paired with an optional compensating rollback.
type SagaStep struct {
	Name       string
	Do         func(ctx context.Context) error
	Compensate func(ctx context.Context) error
}

// StepError pairs a saga step name with the error it returned during compensation.
type StepError struct {
	Step string
	Err  error
}

// SagaError reports a failed saga step together with any compensation errors.
// Unwrap returns Cause so errors.Is/As match the originating failure.
type SagaError struct {
	Saga               string
	FailedStep         string
	Cause              error
	CompensationErrors []StepError
}

// Error implements error.
func (e *SagaError) Error() string {
	msg := fmt.Sprintf("fabriq: saga %q failed at step %q: %v", e.Saga, e.FailedStep, e.Cause)
	if len(e.CompensationErrors) == 0 {
		return msg
	}
	parts := make([]string, 0, len(e.CompensationErrors))
	for _, ce := range e.CompensationErrors {
		parts = append(parts, fmt.Sprintf("%s: %v", ce.Step, ce.Err))
	}
	return msg + " (compensation errors: " + strings.Join(parts, "; ") + ")"
}

// Unwrap returns the originating step failure.
func (e *SagaError) Unwrap() error { return e.Cause }

// Saga executes a sequence of steps and compensates completed steps in reverse
// order if any step fails.
type Saga struct {
	Name  string
	Steps []SagaStep
}

// Execute runs all steps sequentially. On failure at step i, compensations for
// steps i-1 down to 0 run under a non-canceled copy of ctx so shutdown or
// timeout cancellation does not abort rollback mid-flight.
func (s Saga) Execute(ctx context.Context) error {
	if len(s.Steps) == 0 {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "saga requires at least one step")
	}
	for _, step := range s.Steps {
		if step.Name == "" || step.Do == nil {
			return fabriqerr.New(fabriqerr.CodeInvalidInput, "every saga step requires a name and Do function")
		}
	}

	completed := make([]SagaStep, 0, len(s.Steps))
	for _, step := range s.Steps {
		if err := step.Do(ctx); err != nil {
			compCtx := context.WithoutCancel(ctx)
			var compErrs []StepError
			for i := len(completed) - 1; i >= 0; i-- {
				prev := completed[i]
				if prev.Compensate == nil {
					continue
				}
				if cerr := prev.Compensate(compCtx); cerr != nil {
					compErrs = append(compErrs, StepError{Step: prev.Name, Err: cerr})
				}
			}
			return &SagaError{
				Saga:               s.Name,
				FailedStep:         step.Name,
				Cause:              err,
				CompensationErrors: compErrs,
			}
		}
		completed = append(completed, step)
	}
	return nil
}

// CommandStep adapts a fabriq command.Command into a SagaStep whose optional
// compensator receives the command.Result from Do (e.g., to delete the minted
// aggregate ID on rollback).
func CommandStep(name string, exec CommandExecutor, doCmd command.Command, compensate func(res command.Result) *command.Command) SagaStep {
	var result command.Result
	var hasResult bool
	return SagaStep{
		Name: name,
		Do: func(ctx context.Context) error {
			hasResult = false
			result = command.Result{}
			if exec == nil {
				return fabriqerr.New(fabriqerr.CodeInvalidInput, "command step requires an executor")
			}
			res, err := exec.Exec(ctx, doCmd)
			if err != nil {
				return err
			}
			result = res
			hasResult = true
			return nil
		},
		Compensate: func(ctx context.Context) error {
			if compensate == nil || !hasResult {
				return nil
			}
			compCmd := compensate(result)
			if compCmd == nil {
				return nil
			}
			_, err := exec.Exec(ctx, *compCmd)
			return err
		},
	}
}

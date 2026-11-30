// Package prove runs one proof on a proving cluster and measures it.
package prove

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// ErrRefused marks a submission that the cluster refused and that a later try can admit.
var ErrRefused = errors.New("the cluster refused the submission")

// DefaultBudget is the time that the ready wait and the proof each get.
const DefaultBudget = 10 * time.Minute

// CancelTimeout bounds the cancel of a job after the context of the job ended.
const CancelTimeout = 10 * time.Second

const (
	// The ready wait and the submission start to retry at retryDelay and double up to maxRetryDelay.
	retryDelay    = 100 * time.Millisecond
	maxRetryDelay = 5 * time.Second
	// telemetryTimeout caps the telemetry read after Verify, so a slow read never delays the answer much.
	telemetryTimeout = 2 * time.Second
)

// Cluster is the client of one proving cluster.
type Cluster interface {
	// Ready returns nil when the cluster can take a job.
	Ready(ctx context.Context) error
	// Submit returns the id of an admitted job. An error wraps ErrRefused when a retry can help.
	// It comes without an id, so the implementation cancels a job that the cluster admitted.
	Submit(ctx context.Context, input []byte) (id string, err error)
	// Wait returns the proof of the job and reports each phase of the job.
	Wait(ctx context.Context, id string, phase func(string)) (proof []byte, err error)
	Cancel(ctx context.Context, id string) error
	// Telemetry reads what the cluster recorded about a settled job.
	Telemetry(ctx context.Context, id string) (Telemetry, error)
	Close() error
}

// Telemetry holds what the cluster reports about one job.
type Telemetry struct {
	ClusterTime time.Duration
	Pipeline    *Pipeline
}

// Outcome holds the result and the measured times of one proof.
type Outcome struct {
	PublicValues []byte
	ProofBytes   int
	ReadyWait    time.Duration
	SubmitWait   time.Duration
	ProvingTime  time.Duration // from the start of the admitted submission to the return of Verify
	Telemetry    Telemetry
}

// Prover runs proofs on one cluster and verifies each proof.
type Prover struct {
	logger  *slog.Logger
	cluster Cluster
	verify  func(proof []byte) (publicValues []byte, err error)
}

// NewProver returns a prover that proves on cluster and checks each proof with verify.
func NewProver(logger *slog.Logger, cluster Cluster, verify func(proof []byte) ([]byte, error)) *Prover {
	return &Prover{
		logger:  logger.With(slog.String("component", "prove")),
		cluster: cluster,
		verify:  verify,
	}
}

// Prove waits for the cluster and then proves input. The ready wait and the proof each get the full budget.
func (p *Prover) Prove(ctx context.Context, input []byte, budget time.Duration, phase func(string)) (*Outcome, error) {
	started := time.Now()

	readyCtx, cancelReady := context.WithTimeout(ctx, budget)
	defer cancelReady()

	err := Backoff(readyCtx, retryDelay, maxRetryDelay, func() (bool, error) {
		readyErr := p.cluster.Ready(readyCtx)
		if readyErr != nil {
			phase("waiting for the cluster")
		}

		return readyErr != nil, readyErr
	})
	if err != nil {
		return nil, fmt.Errorf("waiting for the cluster: %w", err)
	}

	outcome := &Outcome{ReadyWait: time.Since(started)}

	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	started = time.Now()

	var (
		id        string
		submitted time.Time
	)

	err = Backoff(ctx, retryDelay, maxRetryDelay, func() (bool, error) {
		submitted = time.Now()

		var submitErr error

		id, submitErr = p.cluster.Submit(ctx, input)
		if errors.Is(submitErr, ErrRefused) {
			phase("waiting for the cluster")

			return true, submitErr
		}

		return false, submitErr
	})
	if err != nil {
		return nil, fmt.Errorf("submitting the proof: %w", err)
	}

	outcome.SubmitWait = submitted.Sub(started)

	proof, err := p.cluster.Wait(ctx, id, phase)
	if err != nil {
		cancelCtx, release := context.WithTimeout(context.WithoutCancel(ctx), CancelTimeout)
		defer release()

		if cancelErr := p.cluster.Cancel(cancelCtx, id); cancelErr != nil {
			p.logger.Warn("cancelling the job failed", slog.String("job_id", id), slog.Any("error", cancelErr))
		}

		return nil, fmt.Errorf("waiting for job %s: %w", id, err)
	}

	outcome.ProofBytes = len(proof)

	type telemetryResult struct {
		telemetry Telemetry
		err       error
	}
	// The buffer lets the goroutine end after Prove returns, and the deferred cancel stops its call.
	telemetryResults := make(chan telemetryResult, 1)

	go func() {
		telemetry, telemetryErr := p.cluster.Telemetry(ctx, id)
		telemetryResults <- telemetryResult{telemetry, telemetryErr}
	}()

	outcome.PublicValues, err = p.verify(proof)
	outcome.ProvingTime = time.Since(submitted)

	if err != nil {
		return nil, fmt.Errorf("verifying the proof of job %s: %w", id, err)
	}

	select {
	case result := <-telemetryResults:
		if result.err != nil {
			p.logger.Warn("reading the telemetry failed", slog.String("job_id", id), slog.Any("error", result.err))
		} else {
			outcome.Telemetry = result.telemetry
		}
	case <-time.After(telemetryTimeout):
		p.logger.Warn("reading the telemetry timed out", slog.String("job_id", id), slog.Duration("timeout", telemetryTimeout))
	}

	return outcome, nil
}

// Close closes the cluster client.
func (p *Prover) Close() error {
	return p.cluster.Close()
}

// Backoff calls try until it asks for no retry. The delay starts at delay, doubles up to maxDelay,
// and has no jitter. At the end of ctx it returns the context error and the last error of try.
func Backoff(ctx context.Context, delay, maxDelay time.Duration, try func() (retry bool, err error)) error {
	for ; ; delay = min(2*delay, maxDelay) {
		retry, err := try()
		if !retry {
			return err
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("%w after %w", ctx.Err(), err)
		case <-time.After(delay):
		}
	}
}

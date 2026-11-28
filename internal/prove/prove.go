package prove

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var ErrRefused = errors.New("the cluster refused the submission")

const DefaultBudget = 10 * time.Minute

type Cluster interface {
	Ready(ctx context.Context) error
	// An error wraps ErrRefused when a retry can help. It comes without an id, so the
	// implementation cancels a job that the cluster admitted.
	Submit(ctx context.Context, input []byte) (id string, err error)
	Wait(ctx context.Context, id string, phase func(string)) (proof []byte, err error)
	Cancel(ctx context.Context, id string) error
	Telemetry(ctx context.Context, id string) (Telemetry, error)
	Close() error
}

type Telemetry struct {
	ClusterTime time.Duration
	Pipeline    *Pipeline
}

type Outcome struct {
	PublicValues []byte
	ProofBytes   int
	ReadyWait    time.Duration
	SubmitWait   time.Duration
	ProvingTime  time.Duration // from the start of the admitted submission to the return of Verify
	Telemetry    Telemetry
}

type Prover struct {
	Cluster Cluster
	Verify  func(proof []byte) (publicValues []byte, err error)
	Logf    func(format string, args ...any)
}

func (p *Prover) Prove(ctx context.Context, input []byte, budget time.Duration, phase func(string)) (*Outcome, error) {
	started := time.Now()
	readyCtx, cancelReady := context.WithTimeout(ctx, budget)
	defer cancelReady()
	err := Backoff(readyCtx, 100*time.Millisecond, 5*time.Second, func() (bool, error) {
		err := p.Cluster.Ready(readyCtx)
		if err != nil {
			phase("waiting for the cluster")
		}
		return err != nil, err
	})
	if err != nil {
		return nil, fmt.Errorf("waiting for the cluster: %w", err)
	}
	outcome := &Outcome{ReadyWait: time.Since(started)}

	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	started = time.Now()
	var id string
	var submitted time.Time
	err = Backoff(ctx, 100*time.Millisecond, 5*time.Second, func() (bool, error) {
		submitted = time.Now()
		var err error
		id, err = p.Cluster.Submit(ctx, input)
		if errors.Is(err, ErrRefused) {
			phase("waiting for the cluster")
			return true, err
		}
		return false, err
	})
	if err != nil {
		return nil, fmt.Errorf("submitting the proof: %w", err)
	}
	outcome.SubmitWait = submitted.Sub(started)

	proof, err := p.Cluster.Wait(ctx, id, phase)
	if err != nil {
		cancelCtx, release := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer release()
		if cancelErr := p.Cluster.Cancel(cancelCtx, id); cancelErr != nil {
			p.Logf("cancelling job %s failed: %v", id, cancelErr)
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
		telemetry, err := p.Cluster.Telemetry(ctx, id)
		telemetryResults <- telemetryResult{telemetry, err}
	}()
	outcome.PublicValues, err = p.Verify(proof)
	outcome.ProvingTime = time.Since(submitted)
	if err != nil {
		return nil, fmt.Errorf("verifying the proof of job %s: %w", id, err)
	}

	select {
	case result := <-telemetryResults:
		if result.err != nil {
			p.Logf("reading the telemetry of job %s failed: %v", id, result.err)
		} else {
			outcome.Telemetry = result.telemetry
		}
	case <-time.After(2 * time.Second):
		p.Logf("reading the telemetry of job %s took more than 2s", id)
	}
	return outcome, nil
}

func (p *Prover) Close() error {
	return p.Cluster.Close()
}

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

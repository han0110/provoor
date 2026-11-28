package prove_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/han0110/provoor/internal/prove"
	"github.com/han0110/provoor/internal/prove/provetest"
)

var fixtureProof = []byte("proof")

type memoryCluster struct {
	provetest.Script
	readyFailures int
	submitted     atomic.Int32
	cancelled     atomic.Int32
	cancelErr     error
}

func (c *memoryCluster) Ready(context.Context) error {
	if c.readyFailures > 0 {
		c.readyFailures--
		return errors.New("no worker registered")
	}
	return nil
}

func (c *memoryCluster) Submit(context.Context, []byte) (string, error) {
	if n := int(c.submitted.Add(1)); n <= c.Refusals {
		return "", fmt.Errorf("%w with refusal %d", prove.ErrRefused, n)
	}
	return "job", nil
}

func (c *memoryCluster) Wait(ctx context.Context, _ string, _ func(string)) ([]byte, error) {
	if c.Hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return fixtureProof, nil
}

func (c *memoryCluster) Cancel(ctx context.Context, _ string) error {
	c.cancelled.Add(1)
	c.cancelErr = ctx.Err()
	return nil
}

func (c *memoryCluster) Telemetry(context.Context, string) (prove.Telemetry, error) {
	return prove.Telemetry{ClusterTime: time.Second}, nil
}

func (c *memoryCluster) Close() error { return nil }

func (c *memoryCluster) Prover() *prove.Prover {
	return &prove.Prover{
		Cluster: c,
		Verify:  func(proof []byte) ([]byte, error) { return proof, nil },
		Logf:    func(string, ...any) {},
	}
}

func (c *memoryCluster) Submitted() int { return int(c.submitted.Load()) }
func (c *memoryCluster) Cancelled() int { return int(c.cancelled.Load()) }

func (c *memoryCluster) prove(ctx context.Context, budget time.Duration) (*prove.Outcome, error) {
	return c.Prover().Prove(ctx, []byte("input"), budget, func(string) {})
}

func TestBudgetExpiresInRefusals(t *testing.T) {
	c := &memoryCluster{Script: provetest.Script{Refusals: 100}}
	_, err := c.prove(t.Context(), 250*time.Millisecond)
	if !errors.Is(err, prove.ErrRefused) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v, want a refusal and the end of the budget", err)
	}
	if last := fmt.Sprintf("refusal %d", c.Submitted()); !strings.HasSuffix(err.Error(), last) {
		t.Errorf("error %q does not end with the last refusal %q", err, last)
	}
}

// The ready wait ends with its own budget, and the proof gets a full budget after it.
func TestReadyWaitHasItsOwnBudget(t *testing.T) {
	for _, tc := range []struct {
		readyFailures int
		want          string
		minElapsed    time.Duration
	}{
		{readyFailures: 2, want: "waiting for job", minElapsed: 700 * time.Millisecond},
		{readyFailures: 100, want: "waiting for the cluster"},
	} {
		c := &memoryCluster{readyFailures: tc.readyFailures, Script: provetest.Script{Hang: true}}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		refusals := 0
		started := time.Now()
		_, err := c.Prover().Prove(ctx, []byte("input"), 400*time.Millisecond, func(string) { refusals++ })
		elapsed := time.Since(started)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), tc.want) || refusals == 0 {
			t.Errorf("Prove after %d ready failures = %v with %d phase reports, want %q at the end of a budget and a report", tc.readyFailures, err, refusals, tc.want)
		}
		if elapsed < tc.minElapsed || elapsed > tc.minElapsed+time.Second {
			t.Errorf("Prove after %d ready failures took %v, want %v to 1s more", tc.readyFailures, elapsed, tc.minElapsed)
		}
	}
}

func TestWaitErrorCancels(t *testing.T) {
	c := &memoryCluster{Script: provetest.Script{Hang: true}}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.prove(ctx, time.Minute); err == nil {
		t.Fatal("Prove succeeded after the caller context ended")
	}
	if c.Cancelled() != 1 || c.cancelErr != nil {
		t.Errorf("cancelled %d times with context error %v, want once with a live context", c.Cancelled(), c.cancelErr)
	}
}

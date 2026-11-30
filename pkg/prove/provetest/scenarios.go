// Package provetest holds the scenarios that each prove.Cluster passes against a fake server.
package provetest

import (
	"bytes"
	"cmp"
	"context"
	"testing"
	"time"

	"github.com/han0110/provoor/pkg/prove"
)

// Script sets the faults of the fake server for one scenario.
type Script struct {
	Refusals      int  // refused submissions before the admitted one
	Hang          bool // the proof does not settle
	DropWait      bool // the transport fails in the wait
	FailTelemetry bool
}

// Fake is a fake cluster server and the real client that talks to it.
type Fake interface {
	Prover() *prove.Prover // the real client and the real verifier against a fake server
	Submitted() int
	Cancelled() int
	PublicValues() []byte // of the fixture proof
	ProofBytes() int      // of the fixture proof
}

// Run proves through a fresh fake for each scenario and checks the outcome, the submissions, and the cancels.
func Run(t *testing.T, start func(t *testing.T, s Script) Fake) {
	t.Helper()

	for _, scenario := range []struct {
		name          string
		script        Script
		budget        time.Duration
		cancelAfter   time.Duration
		wantErr       bool
		wantSubmitted int
		minSubmitWait time.Duration
	}{
		{name: "success", wantSubmitted: 1},
		{name: "refused then admitted", script: Script{Refusals: 2}, wantSubmitted: 3, minSubmitWait: 300 * time.Millisecond},
		{name: "timeout", script: Script{Hang: true}, budget: 300 * time.Millisecond, wantErr: true, wantSubmitted: 1},
		{name: "cancelled context", script: Script{Hang: true}, cancelAfter: 100 * time.Millisecond, wantErr: true, wantSubmitted: 1},
		{name: "transport error", script: Script{DropWait: true}, wantErr: true, wantSubmitted: 1},
		{name: "telemetry failure", script: Script{FailTelemetry: true}, wantSubmitted: 1},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			fake := start(t, scenario.script)
			prover := fake.Prover()

			t.Cleanup(func() {
				if err := prover.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if scenario.cancelAfter > 0 {
				time.AfterFunc(scenario.cancelAfter, cancel)
			}

			budget := cmp.Or(scenario.budget, time.Minute)

			started := time.Now()
			outcome, err := prover.Prove(ctx, []byte("input"), budget, func(string) {})
			elapsed := time.Since(started)

			wantCancelled := 0
			if scenario.wantErr {
				wantCancelled = 1

				if err == nil {
					t.Fatal("Prove succeeded, want an error")
				}
			} else if err != nil {
				t.Fatalf("Prove: %v", err)
			}

			if got := fake.Submitted(); got != scenario.wantSubmitted {
				t.Errorf("submitted %d times, want %d", got, scenario.wantSubmitted)
			}

			if got := fake.Cancelled(); got != wantCancelled {
				t.Errorf("cancelled %d times, want %d", got, wantCancelled)
			}

			if scenario.wantErr {
				return
			}

			if !bytes.Equal(outcome.PublicValues, fake.PublicValues()) {
				t.Errorf("public values %x, want %x", outcome.PublicValues, fake.PublicValues())
			}

			if outcome.ProofBytes != fake.ProofBytes() {
				t.Errorf("proof bytes %d, want %d", outcome.ProofBytes, fake.ProofBytes())
			}
			// The backoff starts at 100 ms and doubles.
			if outcome.SubmitWait < scenario.minSubmitWait || outcome.SubmitWait > scenario.minSubmitWait+2*time.Second {
				t.Errorf("submit wait %v, want %v to 2 s more", outcome.SubmitWait, scenario.minSubmitWait)
			}

			if sum := outcome.ReadyWait + outcome.SubmitWait + outcome.ProvingTime; sum > elapsed {
				t.Errorf("ready wait, submit wait, and proving time add up to %v, more than the %v of the call", sum, elapsed)
			}

			if zero := outcome.Telemetry == (prove.Telemetry{}); zero != scenario.script.FailTelemetry {
				t.Errorf("telemetry %+v, want zero only when the telemetry fails", outcome.Telemetry)
			}
		})
	}
}

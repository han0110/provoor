package zisk

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/han0110/provoor/pkg/ereverifier"
	"github.com/han0110/provoor/pkg/prove"
	"github.com/han0110/provoor/pkg/prove/provetest"
	"github.com/han0110/provoor/pkg/zisk/api"
)

// fakeCoordinator answers setup jobs with setupVK and prove jobs with the cluster envelope.
// Setup job ids start with "setup" and prove job ids with "prove".
type fakeCoordinator struct {
	api.UnimplementedZiskCoordinatorApiServer
	t             *testing.T
	script        provetest.Script
	setupVK       []byte
	hashMode      string
	failRegisters int
	failSetup     int   // the setup job with this number fails
	notSetUp      error // the answer to the first prove job
	setupDuration time.Duration
	answer        *api.WaitJobResultResponse // of a prove job, a proof with stats by default
	envelope      []byte
	prover        *prove.Prover
	mu            sync.Mutex
	registers     int
	setups        int
	submitted     int
	cancelled     int
	polled        map[string]bool
}

func startCoordinator(t *testing.T, fake *fakeCoordinator) (*fakeCoordinator, string) {
	t.Helper()
	fake.t = t
	fake.polled = make(map[string]bool)

	fake.envelope = readFixture(t, "cluster-envelope.bin")
	if fake.setupVK == nil {
		fake.setupVK = readFixture(t, "cluster-program-vk.bin")
	}

	if fake.hashMode == "" {
		fake.hashMode = vadcopFinalHashFamily
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	server := grpc.NewServer()

	api.RegisterZiskCoordinatorApiServer(server, fake)
	go func() { _ = server.Serve(listener) }()

	t.Cleanup(server.Stop)

	return fake, "http://" + listener.Addr().String()
}

// dialCoordinator leaves out the supervisor, which listens on a fixed port.
func dialCoordinator(t *testing.T, fake *fakeCoordinator) *fakeCoordinator {
	t.Helper()
	fake, endpoint := startCoordinator(t, fake)

	prover, err := dial(t.Context(), slog.New(slog.DiscardHandler), endpoint, []byte("elf"), readFixture(t, "cluster-program-vk.bin"), retryDelay)
	if err != nil {
		t.Fatal(err)
	}

	fake.prover = prover

	return fake
}

func (f *fakeCoordinator) RegisterGuestProgram(context.Context, *api.RegisterGuestProgramRequest) (*api.RegisterGuestProgramResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.registers++
	if f.registers <= f.failRegisters {
		return nil, status.Error(codes.Unavailable, "coordinator starting")
	}

	return &api.RegisterGuestProgramResponse{HashId: "hash"}, nil
}

func (f *fakeCoordinator) JobRequest(_ context.Context, request *api.JobRequestMessage) (*api.JobResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if request.GetJobKind().GetSetup() != nil {
		f.setups++

		return &api.JobResponse{JobId: fmt.Sprintf("setup-%d", f.setups)}, nil
	}

	if prove := request.GetJobKind().GetProve(); prove.GetHashId() != "hash" || prove.GetProofDest() != api.ProofKind_PROOF_KIND_STARK_MINIMAL ||
		!bytes.Equal(prove.GetInput().GetInline().GetData(), framedStdin([]byte("input"))) {
		f.t.Errorf("prove job %v, want the framed input of hash and a minimal proof", prove)
	}

	f.submitted++
	switch {
	case f.submitted == 1 && f.notSetUp != nil:
		return nil, f.notSetUp
	case f.submitted <= f.script.Refusals:
		return nil, status.Error(codes.Unavailable, "not enough workers")
	}

	return &api.JobResponse{JobId: fmt.Sprintf("prove-%d", f.submitted)}, nil
}

func (f *fakeCoordinator) WaitJobResult(ctx context.Context, request *api.WaitJobResultRequest) (*api.WaitJobResultResponse, error) {
	completed := &api.JobStatus{Status: &api.JobStatus_Completed{Completed: &api.JobStatusCompleted{}}}

	if strings.HasPrefix(request.GetJobId(), "setup") {
		time.Sleep(f.setupDuration)
		f.mu.Lock()
		failed := f.setups == f.failSetup
		f.mu.Unlock()

		if failed {
			return &api.WaitJobResultResponse{JobStatus: &api.JobStatus{Status: &api.JobStatus_Failed{Failed: &api.JobStatusFailed{
				Failure: &api.JobFailure{Kind: &api.JobFailure_Execution{Execution: &api.JobFailureExecution{Reason: "all workers failed setup"}}},
			}}}}, nil
		}

		return &api.WaitJobResultResponse{JobStatus: completed, Result: &api.JobKindResponse{Kind: &api.JobKindResponse_Setup{
			Setup: &api.SetupResponse{Vk: f.setupVK, HashMode: f.hashMode},
		}}}, nil
	}

	f.mu.Lock()
	polled := f.polled[request.GetJobId()]
	f.polled[request.GetJobId()] = true
	f.mu.Unlock()

	switch {
	case f.script.DropWait:
		return nil, status.Error(codes.Unavailable, "connection dropped")
	case !polled:
		return &api.WaitJobResultResponse{JobStatus: &api.JobStatus{Status: &api.JobStatus_Running{
			Running: &api.JobStatusRunning{Phase: api.JobPhase_JOB_PHASE_PROVE.Enum()},
		}}}, nil
	case f.answer != nil:
		return f.answer, nil
	case f.script.Hang:
		<-ctx.Done()

		return nil, ctx.Err()
	}

	stats := &api.ExecutionStats{DurationNanos: uint64(time.Second)}
	if f.script.FailTelemetry {
		stats.ProofStart = timestamppb.Now()
		stats.Tasks = []*api.TaskTiming{{WorkerId: worker0, Phase: api.JobPhase_JOB_PHASE_UNSPECIFIED}}
	}

	return &api.WaitJobResultResponse{JobStatus: completed, Result: &api.JobKindResponse{Kind: &api.JobKindResponse_Prove{
		Prove: &api.ProveResponse{Proof: &api.Proof{Data: f.envelope}, Stats: stats},
	}}}, nil
}

func (f *fakeCoordinator) CancelJob(context.Context, *api.CancelJobRequest) (*api.CancelJobResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.cancelled++

	return &api.CancelJobResponse{}, nil
}

func (f *fakeCoordinator) Prover() *prove.Prover { return f.prover }

func (f *fakeCoordinator) Submitted() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.submitted
}

func (f *fakeCoordinator) Cancelled() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.cancelled
}

func (f *fakeCoordinator) PublicValues() []byte { return readFixture(f.t, "cluster-public-values.bin") }

func (f *fakeCoordinator) ProofBytes() int { return len(f.envelope) }

func TestScenarios(t *testing.T) {
	provetest.Run(t, func(t *testing.T, script provetest.Script) provetest.Fake {
		t.Helper()

		return dialCoordinator(t, &fakeCoordinator{script: script})
	})
}

// A failed registration or setup job is retried, and a setup of another key or
// hash family fails the dial.
func TestDial(t *testing.T) {
	configured, reported := readFixture(t, "cluster-program-vk.bin"), readFixture(t, "program_vk.bin")
	for _, tc := range []struct {
		name              string
		fake              *fakeCoordinator
		registers, setups int
		wantErr           error    // nil for a dial that succeeds
		wantText          []string // the error names each
	}{
		{name: "failed setup", fake: &fakeCoordinator{failSetup: 1}, registers: 1, setups: 2},
		{name: "failed registration", fake: &fakeCoordinator{failRegisters: 1}, registers: 2, setups: 1},
		{name: "other key", fake: &fakeCoordinator{setupVK: reported}, registers: 1, setups: 1, wantErr: errSetupMismatch, wantText: []string{fmt.Sprintf("%x", configured), fmt.Sprintf("%x", reported)}},
		{name: "other hash family", fake: &fakeCoordinator{hashMode: "poseidon2"}, registers: 1, setups: 1, wantErr: errSetupMismatch, wantText: []string{"poseidon2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake, endpoint := startCoordinator(t, tc.fake)

			prover, err := dial(t.Context(), slog.New(slog.DiscardHandler), endpoint, []byte("elf"), configured, 10*time.Millisecond)
			if err == nil {
				_ = prover.Close()
			}

			if !errors.Is(err, tc.wantErr) {
				t.Errorf("dial = %v, want %v", err, tc.wantErr)
			}

			for _, text := range tc.wantText {
				if err != nil && !strings.Contains(err.Error(), text) {
					t.Errorf("dial = %v, want it to hold %s", err, text)
				}
			}

			fake.mu.Lock()
			defer fake.mu.Unlock()

			if fake.registers != tc.registers || fake.setups != tc.setups {
				t.Errorf("ran %d registrations and %d setup jobs, want %d and %d", fake.registers, fake.setups, tc.registers, tc.setups)
			}
		})
	}
}

func TestWaitResults(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   *api.JobStatus
		wantErr  error
		wantText string
	}{
		{name: "failed", status: &api.JobStatus{Status: &api.JobStatus_Failed{Failed: &api.JobStatusFailed{Failure: &api.JobFailure{
			Kind: &api.JobFailure_Execution{Execution: &api.JobFailureExecution{Reason: "guest panicked"}},
		}}}}, wantErr: errJobFailed, wantText: "the cluster job failed with an execution error, guest panicked"},
		{name: "cancelled", status: &api.JobStatus{Status: &api.JobStatus_Cancelled{Cancelled: &api.JobStatusCancelled{}}}, wantText: "cancelled"},
		{name: "completed without a proof", status: &api.JobStatus{Status: &api.JobStatus_Completed{Completed: &api.JobStatusCompleted{}}}, wantText: "without a proof"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := dialCoordinator(t, &fakeCoordinator{answer: &api.WaitJobResultResponse{JobStatus: tc.status}})
			defer func() { _ = fake.prover.Close() }()

			_, err := fake.prover.Prove(t.Context(), []byte("input"), time.Minute, func(string) {})
			if err == nil || !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("Prove = %v, want an error with %q", err, tc.wantText)
			}

			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("Prove = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// A restarted coordinator answers NotFound to a prove job, and the registration again restores
// an ELF cache that the restart lost.
func TestLostSetupRunsSetup(t *testing.T) {
	notFound := status.Error(codes.NotFound, "Program exists but setup is not complete: hash")
	for name, coordinator := range map[string]*fakeCoordinator{
		"workers not set up": {notSetUp: status.Error(codes.Unavailable, "Cluster unavailable: workers connected but setup not done; call setup() first")},
		"program not set up": {notSetUp: notFound},
		"setup again fails":  {notSetUp: notFound, failSetup: 2},
	} {
		t.Run(name, func(t *testing.T) {
			coordinator.setupDuration = 100 * time.Millisecond

			fake := dialCoordinator(t, coordinator)
			defer func() { _ = fake.prover.Close() }()

			var phases []string

			outcome, err := fake.prover.Prove(t.Context(), []byte("input"), time.Minute, func(phase string) { phases = append(phases, phase) })
			if err != nil {
				t.Fatalf("Prove: %v", err)
			}

			fake.mu.Lock()
			defer fake.mu.Unlock()

			if fake.registers != 2 || fake.setups != 2 {
				t.Errorf("ran %d registrations and %d setup jobs, want 2 and 2", fake.registers, fake.setups)
			}

			if want := []string{"waiting for the cluster", "prove"}; !slices.Equal(phases, want) {
				t.Errorf("phases %v, want %v", phases, want)
			}
			// The setup again and the first backoff of 100 ms both count as refused time.
			if outcome.SubmitWait < 200*time.Millisecond {
				t.Errorf("submit wait %v, want at least 200ms", outcome.SubmitWait)
			}
		})
	}
}

func TestSubmitErrors(t *testing.T) {
	if err := classifySubmitError(status.Error(codes.Internal, "x")); !errors.Is(err, prove.ErrRefused) {
		t.Errorf("classifySubmitError(Internal) = %v, want refused", err)
	}

	if err := classifySubmitError(status.Error(codes.InvalidArgument, "x")); errors.Is(err, prove.ErrRefused) {
		t.Errorf("classifySubmitError(InvalidArgument) = %v, want not refused", err)
	}

	_, err := (&client{}).Submit(t.Context(), make([]byte, maxMessageBytes))
	if err == nil || errors.Is(err, prove.ErrRefused) || !strings.Contains(err.Error(), "inline cap") {
		t.Errorf("Submit of an oversized input = %v, want a plain error about the inline cap", err)
	}
}

func boundToFixture(t *testing.T, programVK []byte) *client {
	t.Helper()

	verifier, err := ereverifier.New(ereverifier.Zisk, programVK)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(verifier.Close)

	return &client{verifier: verifier}
}

func TestFramedStdin(t *testing.T) {
	for _, tc := range []struct{ data, want []byte }{
		{[]byte{0xaa}, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0xaa, 0, 0, 0, 0, 0, 0, 0}},
		{[]byte{1, 2, 3, 4, 5, 6, 7, 8}, []byte{8, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8}},
	} {
		if got := framedStdin(tc.data); !bytes.Equal(got, tc.want) {
			t.Errorf("framedStdin(%x) = %x, want %x", tc.data, got, tc.want)
		}
	}
}

func TestRestartAddress(t *testing.T) {
	if got, err := restartAddress("http://10.0.0.1:7000"); err != nil || got != "10.0.0.1:7002" {
		t.Errorf("restartAddress = %q, %v, want 10.0.0.1:7002", got, err)
	}

	if _, err := restartAddress("http://10.0.0.1"); err == nil {
		t.Error("an endpoint without a port has no supervisor address to derive")
	}
}

// The supervisor answers only to refuse and otherwise closes, which is how a
// landed request reads on the wire.
func TestAskRestart(t *testing.T) {
	for _, tc := range []struct {
		name, refusal                  string
		silent, unreachable, cancelled bool
		wantErr                        string
	}{
		{name: "landed"},
		{name: "refused", refusal: "expected the verb restart", wantErr: "expected the verb restart"},
		{name: "silent", silent: true, wantErr: "waiting for the coordinator"},
		{name: "context ends", silent: true, cancelled: true, wantErr: "context canceled"},
		{name: "unreachable", unreachable: true, wantErr: "reaching the coordinator supervisor"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}

			t.Cleanup(func() { _ = listener.Close() })

			if tc.unreachable {
				_ = listener.Close()
			}
			// A channel rather than a shared variable, since the socket closing is
			// not an ordering the race detector recognises.
			seen := make(chan string, 1)

			go func() {
				conn, acceptErr := listener.Accept()
				if acceptErr != nil {
					return
				}
				defer func() { _ = conn.Close() }()

				line, _ := bufio.NewReader(conn).ReadString('\n')
				seen <- strings.TrimSpace(line)

				if tc.silent {
					<-t.Context().Done()
				}

				if tc.refusal != "" {
					_, _ = io.WriteString(conn, tc.refusal+"\n")
				}
			}()

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			if tc.cancelled {
				time.AfterFunc(50*time.Millisecond, cancel)
			}

			started := time.Now()

			err = askRestart(ctx, listener.Addr().String())

			if tc.cancelled && time.Since(started) > 500*time.Millisecond {
				t.Errorf("askRestart returned %v after the cancel, want at once", time.Since(started))
			}

			if tc.wantErr == "" {
				if verb := <-seen; err != nil || verb != "restart" {
					t.Errorf("askRestart = %v after sending %q, want nil after restart", err, verb)
				}

				return
			}

			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("askRestart = %v, want an error with %q", err, tc.wantErr)
			}
		})
	}
}

// The ere verifier is the only authority on whether the transcode produces what it accepts.
func TestVerify(t *testing.T) {
	publicValues, err := boundToFixture(t, readFixture(t, "program_vk.bin")).verify(fixtureEnvelope(t).encode())
	if err != nil {
		t.Fatal(err)
	}

	if want := readFixture(t, "public_values.bin"); !bytes.Equal(publicValues, want) {
		t.Errorf("public values = %x, want %x", publicValues, want)
	}
}

func TestVerifyRejects(t *testing.T) {
	changedProof, changedPublicValues := fixtureEnvelope(t), fixtureEnvelope(t)
	changedProof.proofWords[len(changedProof.proofWords)/2] ^= 1
	changedPublicValues.publicValues[programVKWords] ^= 0xff
	// The transcode writes the layout the ere decoder reads, so no small change
	// of an envelope reaches ereverifier.ErrDecodeProof.
	for _, tc := range []struct {
		name     string
		envelope []byte
		closed   bool
		wantErr  error
		wantText string
	}{
		{name: "another program", envelope: readFixture(t, "cluster-envelope.bin"), wantErr: ereverifier.ErrVerify},
		{name: "changed proof", envelope: changedProof.encode(), wantErr: ereverifier.ErrVerify},
		{name: "changed public values", envelope: changedPublicValues.encode(), wantErr: ereverifier.ErrVerify},
		{name: "undecodable bytes", envelope: []byte("not-an-envelope"), wantText: "unknown proof body variant"},
		{name: "closed verifier", envelope: fixtureEnvelope(t).encode(), closed: true, wantErr: ereverifier.ErrNullPtr, wantText: "running the verifier"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := boundToFixture(t, readFixture(t, "program_vk.bin"))
			if tc.closed {
				c.verifier.Close()
			}

			_, err := c.verify(tc.envelope)
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("verify = %v, want %v", err, tc.wantErr)
			}

			if tc.wantText != "" && (err == nil || !strings.Contains(err.Error(), tc.wantText)) {
				t.Errorf("verify = %v, want an error with %q", err, tc.wantText)
			}
		})
	}
}

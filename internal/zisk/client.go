package zisk

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/han0110/provoor/internal/ereverifier"
	"github.com/han0110/provoor/internal/prove"
	"github.com/han0110/provoor/internal/zisk/api"
)

const (
	maxMessageBytes = 128 << 20 // the cap the coordinator enforces on inline input
	readyBudget     = 300 * time.Second
	registerTimeout = 60 * time.Second
	setupTimeout    = 600 * time.Second
	restartTimeout  = 30 * time.Second
	// The coordinator answers a terminal status at once, so the hold only spaces the phase reports.
	waitHoldSeconds = 60
)

var retryDelay = 5 * time.Second

var (
	errJobFailed     = errors.New("the cluster job failed")
	errSetupMismatch = errors.New("the cluster setup does not match the guest")
)

type client struct {
	elf      []byte
	hashID   string
	vk       []byte
	conn     *grpc.ClientConn
	api      api.ZiskCoordinatorApiClient
	verifier *ereverifier.Verifier
	stats    sync.Map // job id to the *api.ExecutionStats of its answer
}

// The restart clears the guests that the coordinator would replay to each registering worker.
func Dial(ctx context.Context, endpoint string, elf, vk []byte) (*prove.Prover, error) {
	address, err := restartAddress(endpoint)
	if err != nil {
		return nil, err
	}
	if err := askRestart(ctx, address); err != nil {
		return nil, err
	}
	return dial(ctx, endpoint, elf, vk)
}

func dial(ctx context.Context, endpoint string, elf, vk []byte) (*prove.Prover, error) {
	conn, err := grpc.NewClient(strings.TrimPrefix(endpoint, "http://"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes), grpc.MaxCallSendMsgSize(maxMessageBytes)),
	)
	if err != nil {
		return nil, fmt.Errorf("dialing coordinator %s: %w", endpoint, err)
	}
	verifier, err := ereverifier.New(ereverifier.Zisk, vk)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("binding a verifier to program vk %x: %w", vk, err)
	}
	c := &client{elf: elf, vk: vk, conn: conn, api: api.NewZiskCoordinatorApiClient(conn), verifier: verifier}

	readyCtx, cancel := context.WithTimeout(ctx, readyBudget)
	defer cancel()
	err = prove.Backoff(readyCtx, retryDelay, retryDelay, func() (bool, error) {
		var err error
		c.hashID, err = c.register(readyCtx)
		return err != nil, err
	})
	if err == nil {
		err = prove.Backoff(readyCtx, retryDelay, retryDelay, func() (bool, error) {
			err := c.setup(ctx)
			return errors.Is(err, prove.ErrRefused) || errors.Is(err, errJobFailed), err
		})
	}
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	return &prove.Prover{Cluster: c, Verify: c.verify}, nil
}

// The supervisor writes back only to refuse and holds the connection until the coordinator exits,
// so a clean end of stream is the restart landing.
func askRestart(ctx context.Context, address string) error {
	ctx, cancel := context.WithTimeout(ctx, restartTimeout)
	defer cancel()

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return fmt.Errorf("reaching the coordinator supervisor on %s: %w", address, err)
	}
	defer func() { _ = conn.Close() }()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if _, err := io.WriteString(conn, "restart\n"); err != nil {
		return fmt.Errorf("asking %s to restart the coordinator: %w", address, err)
	}
	refusal, err := bufio.NewReader(conn).ReadString('\n')
	if answer := strings.TrimSpace(refusal); answer != "" {
		return fmt.Errorf("coordinator supervisor on %s answered %q", address, answer)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("waiting for the coordinator on %s to end: %w", address, err)
	}
	return nil
}

func restartAddress(endpoint string) (string, error) {
	host, _, err := net.SplitHostPort(strings.TrimPrefix(endpoint, "http://"))
	if err != nil {
		return "", fmt.Errorf("coordinator endpoint %q: %w", endpoint, err)
	}
	return net.JoinHostPort(host, strconv.Itoa(coordinatorRestartPort)), nil
}

// A second registration of a registered program changes nothing.
func (c *client) register(ctx context.Context) (hashID string, err error) {
	ctx, cancel := context.WithTimeout(ctx, registerTimeout)
	defer cancel()
	registered, err := c.api.RegisterGuestProgram(ctx, &api.RegisterGuestProgramRequest{ZiskElf: c.elf})
	if err != nil {
		return "", fmt.Errorf("registering the guest program: %w", err)
	}
	return registered.HashId, nil
}

// A cluster that derives another key from the ELF proves a different program.
func (c *client) setup(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	job, err := c.api.JobRequest(ctx, &api.JobRequestMessage{JobKind: &api.JobKind{Kind: &api.JobKind_Setup{Setup: &api.SetupRequest{
		HashId: c.hashID,
	}}}})
	if err != nil {
		return fmt.Errorf("submitting the setup job: %w", classifySubmitError(err))
	}
	result, err := c.waitJob(ctx, job.JobId, func(string) {})
	if err != nil && !errors.Is(err, errJobFailed) {
		cancelCtx, release := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer release()
		if cancelErr := c.Cancel(cancelCtx, job.JobId); cancelErr != nil {
			err = fmt.Errorf("%w, and cancelling it failed: %v", err, cancelErr)
		}
	}
	if err != nil {
		return fmt.Errorf("setup job %s: %w", job.JobId, err)
	}
	setup := result.GetSetup()
	switch {
	case setup == nil:
		return fmt.Errorf("setup job %s completed without a setup result", job.JobId)
	case setup.GetHashMode() != vadcopFinalHashFamily:
		return fmt.Errorf("%w, the cluster hash family is %q and not %s", errSetupMismatch, setup.GetHashMode(), vadcopFinalHashFamily)
	case !bytes.Equal(setup.GetVk(), c.vk):
		return fmt.Errorf("%w, the cluster reports program vk %x for guest program %s, expected %x", errSetupMismatch, setup.GetVk(), c.hashID, c.vk)
	}
	return nil
}

func (c *client) Ready(context.Context) error {
	return nil
}

func (c *client) Submit(ctx context.Context, input []byte) (string, error) {
	framed := framedStdin(input)
	if len(framed) > maxMessageBytes {
		return "", fmt.Errorf("framed input of %d bytes exceeds the %d byte inline cap", len(framed), maxMessageBytes)
	}
	job, err := c.api.JobRequest(ctx, &api.JobRequestMessage{JobKind: &api.JobKind{Kind: &api.JobKind_Prove{Prove: &api.ProveRequest{
		HashId:    c.hashID,
		Input:     &api.InputKind{Kind: &api.InputKind_Inline{Inline: &api.InputChunk{Data: framed}}},
		ProofDest: api.ProofKind_PROOF_KIND_STARK_MINIMAL,
	}}}})
	if err == nil {
		return job.JobId, nil
	}
	// A restarted coordinator forgets the setup, and it can lose the registration too.
	// A worker without the setup is named only in the message.
	if status.Code(err) == codes.NotFound || strings.Contains(status.Convert(err).Message(), "setup not done") {
		if _, registerErr := c.register(ctx); registerErr != nil {
			return "", classifySubmitError(registerErr)
		}
		// A setup job can fail while the workers come back.
		if setupErr := c.setup(ctx); errors.Is(setupErr, errJobFailed) {
			return "", fmt.Errorf("%w: %w", prove.ErrRefused, setupErr)
		} else if setupErr != nil {
			return "", fmt.Errorf("running the setup again: %w", setupErr)
		}
		return "", fmt.Errorf("%w: %w", prove.ErrRefused, err)
	}
	return "", fmt.Errorf("submitting the prove job: %w", classifySubmitError(err))
}

func classifySubmitError(err error) error {
	if code := status.Code(err); code == codes.Unavailable || code == codes.Internal {
		return fmt.Errorf("%w: %w", prove.ErrRefused, err)
	}
	return err
}

func (c *client) Wait(ctx context.Context, id string, phase func(string)) ([]byte, error) {
	result, err := c.waitJob(ctx, id, phase)
	if err != nil {
		return nil, err
	}
	proof := result.GetProve().GetProof()
	if proof == nil {
		return nil, errors.New("the job completed without a proof")
	}
	c.stats.Store(id, result.GetProve().GetStats())
	return proof.Data, nil
}

func (c *client) waitJob(ctx context.Context, id string, phase func(string)) (*api.JobKindResponse, error) {
	hold := uint32(waitHoldSeconds)
	for {
		answer, err := c.api.WaitJobResult(ctx, &api.WaitJobResultRequest{JobId: id, TimeoutSeconds: &hold})
		if err != nil {
			return nil, err
		}
		switch jobStatus := answer.GetJobStatus().GetStatus().(type) {
		case *api.JobStatus_Completed:
			return answer.GetResult(), nil
		case *api.JobStatus_Failed:
			return nil, fmt.Errorf("%w with %s", errJobFailed, failureReason(jobStatus.Failed.GetFailure()))
		case *api.JobStatus_Cancelled:
			return nil, errors.New("the job was cancelled")
		case *api.JobStatus_Queued:
			phase("queued")
		case *api.JobStatus_Running:
			phase(runningPhase(jobStatus.Running.GetPhase()))
		case *api.JobStatus_WaitingForInput:
			phase("waiting for input")
		default:
			return nil, errors.New("the job answered without a status")
		}
	}
}

func runningPhase(phase api.JobPhase) string {
	switch phase {
	case api.JobPhase_JOB_PHASE_CONTRIBUTIONS:
		return "contributions"
	case api.JobPhase_JOB_PHASE_PROVE:
		return "prove"
	case api.JobPhase_JOB_PHASE_RECURSE:
		return "recurse"
	default:
		return "running"
	}
}

func failureReason(failure *api.JobFailure) string {
	switch kind := failure.GetKind().(type) {
	case *api.JobFailure_Timeout:
		return fmt.Sprintf("a timeout in phase %s", kind.Timeout.GetPhase())
	case *api.JobFailure_Input:
		return "an input error, " + kind.Input.Reason
	case *api.JobFailure_Execution:
		return "an execution error, " + kind.Execution.Reason
	case *api.JobFailure_Internal:
		return "an internal error with trace " + kind.Internal.TraceId
	case *api.JobFailure_Cancelled:
		return "a cancellation"
	default:
		return "an unknown failure"
	}
}

func (c *client) Cancel(ctx context.Context, id string) error {
	_, err := c.api.CancelJob(ctx, &api.CancelJobRequest{JobId: id})
	return err
}

func (c *client) Telemetry(_ context.Context, id string) (prove.Telemetry, error) {
	kept, _ := c.stats.LoadAndDelete(id)
	stats, _ := kept.(*api.ExecutionStats)
	if stats == nil {
		return prove.Telemetry{}, fmt.Errorf("job %s answered without statistics", id)
	}
	pipeline, err := mapPipeline(stats)
	if err != nil {
		return prove.Telemetry{}, fmt.Errorf("mapping the timeline of job %s: %w", id, err)
	}
	return prove.Telemetry{ClusterTime: time.Duration(stats.GetDurationNanos()), Pipeline: pipeline}, nil
}

func (c *client) Close() error {
	c.verifier.Close()
	return c.conn.Close()
}

func (c *client) String() string {
	return "hash " + c.hashID
}

// The transcode rejects a malformed envelope, so a decode failure is a fault of the transcode.
func (c *client) verify(envelope []byte) ([]byte, error) {
	proof, err := transcodeProof(envelope)
	if err != nil {
		return nil, err
	}
	publicValues, err := c.verifier.Verify(proof)
	switch {
	case errors.Is(err, ereverifier.ErrDecodeProof):
		return nil, fmt.Errorf("decoding the transcoded proof: %w", err)
	case errors.Is(err, ereverifier.ErrVerify):
		return nil, fmt.Errorf("verifying the proof: %w", err)
	case err != nil:
		return nil, fmt.Errorf("running the verifier: %w", err)
	}
	return publicValues, nil
}

// The guest stdin reader expects a u64 length prefix and zero padding to eight bytes.
func framedStdin(data []byte) []byte {
	framed := make([]byte, (8+len(data)+7)/8*8)
	binary.LittleEndian.PutUint64(framed, uint64(len(data)))
	copy(framed[8:], data)
	return framed
}

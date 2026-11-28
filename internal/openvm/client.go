package openvm

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net"
	"net/http"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/han0110/provoor/internal/ereverifier"
	"github.com/han0110/provoor/internal/prove"
)

const (
	requestTimeout = 300 * time.Second // sized for multi-megabyte uploads and downloads
	connectTimeout = 10 * time.Second
	streamSilence  = 60 * time.Second
	reconnectDelay = time.Second
)

var errStreamRefused = errors.New("the status stream was refused")

type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("the manager answered %d %s", e.code, e.body)
}

type client struct {
	program  string
	endpoint string
	requests *http.Client
	stream   *http.Client // no total timeout, a watchdog drops a silent stream
	verifier *ereverifier.Verifier
}

func Dial(ctx context.Context, endpoint string, elf, vk []byte) (*prove.Prover, error) {
	program := programName(elf)
	verifier, err := ereverifier.New(ereverifier.OpenVM, vk)
	if err != nil {
		return nil, fmt.Errorf("binding a verifier to program %s: %w", program, err)
	}
	transport := &http.Transport{DialContext: (&net.Dialer{Timeout: connectTimeout}).DialContext}
	c := &client{
		program:  program,
		endpoint: strings.TrimRight(endpoint, "/"),
		requests: &http.Client{Timeout: requestTimeout, Transport: transport},
		stream:   &http.Client{Transport: transport},
		verifier: verifier,
	}
	served, err := c.send(ctx, http.MethodGet, "/vk/"+program, "", nil, nil)
	var status *statusError
	switch {
	case errors.As(err, &status) && status.code == http.StatusNotFound:
		err = fmt.Errorf("program %s is not in the cluster loadout, deploy a cluster with this guest ELF: %w", program, err)
	case err != nil:
		err = fmt.Errorf("reading the verifying key of program %s: %w", program, err)
	case !bytes.Equal(served, vk):
		err = fmt.Errorf("the cluster serves program %s under a verifying key of sha256 %x, the configured key has sha256 %x",
			program, sha256.Sum256(served), sha256.Sum256(vk))
	}
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	return &prove.Prover{Cluster: c, Verify: c.verify}, nil
}

func (c *client) Ready(ctx context.Context) error {
	_, err := c.send(ctx, http.MethodGet, "/readyz", "", nil, nil)
	return err
}

func (c *client) Submit(ctx context.Context, input []byte) (string, error) {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	id := hex.EncodeToString(raw[:]) // the manager uses the id as a directory name

	// Writes to a bytes.Buffer cannot fail.
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	part, _ := writer.CreateFormFile("input", "input.bin")
	writeStdin(part, input)
	_ = writer.Close()
	if _, err := c.send(ctx, http.MethodPost, "/upload_input/"+id, writer.FormDataContentType(), &form, nil); err != nil {
		return "", fmt.Errorf("uploading the input of proof %s: %w", id, classifyStartError(err))
	}

	deadline, ok := ctx.Deadline()
	if !ok {
		panic("submit needs a context with a deadline")
	}
	start, _ := json.Marshal(map[string]any{
		"proof_uuid":             id,
		"program":                map[string]any{"name": c.program, "version": programVersion},
		"input_already_uploaded": false,
		// Rounded up, so the manager never ends a proof before the loop does.
		"timeout_secs": max(1, int64(math.Ceil(time.Until(deadline).Seconds()))),
	})
	_, err := c.send(ctx, http.MethodPost, "/start_proof", "application/json", bytes.NewReader(start), nil)
	if err == nil {
		return id, nil
	}
	// The manager keeps the staged input of a refused proof for minutes, and a lost answer can
	// leave the proof running.
	refusal := classifyStartError(err)
	cancelCtx, release := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer release()
	if cancelErr := c.Cancel(cancelCtx, id); cancelErr != nil {
		refusal = fmt.Errorf("%w, and cancelling it failed: %v", refusal, cancelErr)
	}
	return "", fmt.Errorf("starting proof %s: %w", id, refusal)
}

// A transport error and each answer that clears on its own wrap prove.ErrRefused.
func classifyStartError(err error) error {
	var status *statusError
	if !errors.As(err, &status) {
		return fmt.Errorf("%w: %w", prove.ErrRefused, err)
	}
	switch {
	case status.code == http.StatusConflict && strings.Contains(status.body, "program_not_in_loadout"):
		return fmt.Errorf("the program is not in the cluster loadout: %w", err)
	case status.code == http.StatusConflict, status.code == http.StatusServiceUnavailable,
		// A refused dispatch and a failed input fan-out clear without action.
		status.code == http.StatusInternalServerError &&
			(strings.Contains(status.body, "failed to accept work") || strings.Contains(status.body, "upload input to workers")):
		return fmt.Errorf("%w: %w", prove.ErrRefused, err)
	}
	return err
}

// The manager replays the status on each subscription, so a reconnect loses nothing.
func (c *client) Wait(ctx context.Context, id string, phase func(string)) ([]byte, error) {
	var lastErr error
	for {
		status, reason, err := c.streamStatus(ctx, id, phase)
		switch {
		case errors.Is(err, errStreamRefused):
			return nil, fmt.Errorf("streaming the status: %w", err)
		case status == "completed":
			proof, err := c.send(ctx, http.MethodGet, "/proof/"+id, "", nil, nil)
			if err != nil {
				return nil, fmt.Errorf("downloading the proof: %w", err)
			}
			return proof, nil
		case status == "failed":
			return nil, fmt.Errorf("the proof failed: %s", reason)
		case status == "canceled":
			return nil, errors.New("the proof was cancelled")
		case err != nil && ctx.Err() == nil:
			lastErr = err
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return nil, fmt.Errorf("%w after %w", ctx.Err(), lastErr)
			}
			return nil, ctx.Err()
		case <-time.After(reconnectDelay):
		}
	}
}

func (c *client) streamStatus(ctx context.Context, id string, phase func(string)) (string, string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint+"/proof_events/"+id, nil)
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := c.stream.Do(req)
	if err != nil {
		return "", "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("%w: %w", errStreamRefused, &statusError{resp.StatusCode, readBody(resp.Body)})
	}

	watchdog := time.AfterFunc(streamSilence, cancel)
	defer watchdog.Stop()
	scanner := bufio.NewScanner(resp.Body)
	event, data := "", ""
	for scanner.Scan() {
		watchdog.Reset(streamSilence)
		line := scanner.Text()
		switch {
		case line == "":
			if event == "status" && data != "" {
				status, reason, err := parseProofStatus(data)
				if err != nil {
					return "", "", err
				}
				// The transient failing status always becomes failed.
				if status == "completed" || status == "failed" || status == "canceled" {
					return status, reason, nil
				}
				phase(status)
			}
			event, data = "", ""
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		}
	}
	return "", "", scanner.Err()
}

// A status is a bare JSON string without a reason, or a single-key object with one.
func parseProofStatus(data string) (string, string, error) {
	var plain string
	if json.Unmarshal([]byte(data), &plain) == nil {
		return plain, "", nil
	}
	var tagged map[string]string
	if err := json.Unmarshal([]byte(data), &tagged); err != nil {
		return "", "", fmt.Errorf("parsing proof status %q: %w", data, err)
	}
	for status, reason := range tagged {
		return status, reason, nil
	}
	return "", "", fmt.Errorf("empty proof status %q", data)
}

func (c *client) Cancel(ctx context.Context, id string) error {
	body, _ := json.Marshal(map[string]string{"proof_uuid": id})
	_, err := c.send(ctx, http.MethodPost, "/cancel_proof", "application/json", bytes.NewReader(body), nil)
	return err
}

// The manager evicts a settled proof from memory after a few minutes.
func (c *client) Telemetry(ctx context.Context, id string) (prove.Telemetry, error) {
	var state struct {
		E2ELatencyMs *float64 `json:"e2e_latency_ms"`
	}
	var view pipelineView
	var workers workerList
	var group errgroup.Group
	for path, result := range map[string]any{"/proof_state/" + id: &state, "/proof_pipeline/" + id: &view, "/workers": &workers} {
		group.Go(func() error {
			if _, err := c.send(ctx, http.MethodGet, path, "", nil, result); err != nil {
				return fmt.Errorf("reading %s: %w", path, err)
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return prove.Telemetry{}, err
	}
	if state.E2ELatencyMs == nil {
		return prove.Telemetry{}, fmt.Errorf("proof %s reported no e2e latency", id)
	}
	pipeline, err := mapPipeline(&view, workers.Workers)
	if err != nil {
		return prove.Telemetry{}, err
	}
	return prove.Telemetry{ClusterTime: time.Duration(*state.E2ELatencyMs * float64(time.Millisecond)), Pipeline: pipeline}, nil
}

func (c *client) Close() error {
	c.verifier.Close()
	c.requests.CloseIdleConnections() // the stream client shares the transport
	return nil
}

func (c *client) String() string {
	return "program " + c.program
}

func (c *client) verify(proof []byte) ([]byte, error) {
	publicValues, err := c.verifier.Verify(proof)
	switch {
	case errors.Is(err, ereverifier.ErrDecodeProof):
		return nil, fmt.Errorf("decoding the proof envelope: %w", err)
	case errors.Is(err, ereverifier.ErrVerify):
		return nil, fmt.Errorf("verifying the proof: %w", err)
	case err != nil:
		return nil, fmt.Errorf("running the verifier: %w", err)
	}
	return publicValues, nil
}

// Each manager endpoint answers success with 200.
func (c *client) send(ctx context.Context, method, path, contentType string, body io.Reader, result any) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint+path, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.requests.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, &statusError{resp.StatusCode, readBody(resp.Body)}
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil || result == nil {
		return raw, err
	}
	return raw, json.Unmarshal(raw, result)
}

// writeStdin writes the SDK StdIn with one byte string and no deferrals in the legacy bincode layout.
func writeStdin(w io.Writer, data []byte) {
	_ = binary.Write(w, binary.LittleEndian, []uint64{1, uint64(len(data))})
	_, _ = w.Write(data)
	_, _ = w.Write(make([]byte, 8))
}

func readBody(body io.Reader) string {
	raw, _ := io.ReadAll(io.LimitReader(body, 4096))
	return strings.TrimSpace(string(raw))
}

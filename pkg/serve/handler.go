package serve

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/han0110/provoor/pkg/prove"
)

const (
	methodClientVersion = "web3_clientVersion"
	methodProve         = "engine_proveStatelessValidator"
)

// The JSON-RPC 2.0 error codes.
const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeServerError    = -32000
)

const (
	// maxRequestBytes holds a stateless input of 128 MiB in hex and the rest of the request.
	maxRequestBytes = 257 << 20
	// maxPreallocatedBytes caps the buffer that a claimed content length allocates before the body arrives.
	maxPreallocatedBytes = 64 << 20
	// maxFailedWarmups failed re-warms in a row end the run, so a cluster that stays down cannot fail each later test.
	maxFailedWarmups = 3
)

type request struct {
	Method string          `json:"method"`
	Params []provePayload  `json:"params"`
	ID     json.RawMessage `json:"id"`
}

type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type provePayload struct {
	BlockHash               string   `json:"blockHash"`               //nolint:tagliatelle // benchmarkoor sends this key
	BlockNumber             string   `json:"blockNumber"`             //nolint:tagliatelle // benchmarkoor sends this key
	GasUsed                 string   `json:"gasUsed"`                 //nolint:tagliatelle // benchmarkoor sends this key
	StatelessInput          hexBytes `json:"statelessInput"`          //nolint:tagliatelle // benchmarkoor sends this key
	ExpectedStatelessOutput hexBytes `json:"expectedStatelessOutput"` //nolint:tagliatelle // benchmarkoor sends this key
}

// The JSON decoder stops at an UnmarshalJSON error and leaves the id unread.
type hexBytes struct {
	bytes   []byte
	invalid bool
}

func (h *hexBytes) UnmarshalJSON(data []byte) error {
	digits, prefixed := bytes.CutPrefix(data, []byte(`"0x`))

	digits, quoted := bytes.CutSuffix(digits, []byte(`"`))
	if !prefixed || !quoted {
		h.invalid = true

		return nil
	}

	h.bytes = make([]byte, hex.DecodedLen(len(digits)))
	_, err := hex.Decode(h.bytes, digits)
	h.invalid = err != nil

	return nil
}

func (h hexBytes) check(name string) error {
	if h.invalid {
		return fmt.Errorf("%s is not a 0x-prefixed hex string", name)
	}

	if h.bytes == nil {
		return fmt.Errorf("%s is required", name)
	}

	return nil
}

// The committed output is echoed only on a mismatch.
type payloadStatus struct {
	Status          string `json:"status"`
	ValidationError string `json:"validationError,omitempty"` //nolint:tagliatelle // benchmarkoor reads this key
	StatelessOutput string `json:"statelessOutput,omitempty"` //nolint:tagliatelle // benchmarkoor reads this key
}

// block, timing, and throughput reuse the block-log field names that the UI dashboards read.
type metricLine struct {
	Block                        metricBlock      `json:"block"`
	Timing                       metricTiming     `json:"timing"`
	Throughput                   metricThroughput `json:"throughput"`
	StatelessInputSize           int              `json:"statelessInputSize"`           //nolint:tagliatelle // the benchmarkoor UI reads this key
	ProvingTimeMs                int64            `json:"provingTimeMs"`                //nolint:tagliatelle // the vet-result facts read this key
	ClusterReportedProvingTimeMs int64            `json:"clusterReportedProvingTimeMs"` //nolint:tagliatelle // the benchmarkoor UI reads this key
	ProofSize                    int              `json:"proofSize"`                    //nolint:tagliatelle // the benchmarkoor UI reads this key
	OutputMatched                bool             `json:"outputMatched"`                //nolint:tagliatelle // the vet-result facts read this key
	Pipeline                     *prove.Pipeline  `json:"pipeline,omitempty"`
}

type metricBlock struct {
	Number  uint64 `json:"number"`
	Hash    string `json:"hash"`
	GasUsed uint64 `json:"gas_used"`
}

type metricTiming struct {
	TotalMs int64 `json:"total_ms"`
}

type metricThroughput struct {
	MGasPerSec float64 `json:"mgas_per_sec"`
}

func (s *Server) handleRPC(w http.ResponseWriter, r *http.Request) {
	req, err := decodeRequest(w, r)
	result, rpcErr := s.dispatch(r.Context(), &req, err)
	writeResponse(w, &response{JSONRPC: "2.0", ID: req.ID, Result: result, Error: rpcErr})
}

// decodeRequest reads the full body before it decodes, which also lets net/http see a client that goes away
// and end the request context. A type error leaves the method and the id decoded.
func decodeRequest(w http.ResponseWriter, r *http.Request) (request, error) {
	var req request

	// The buffer has the claimed size, up to its cap, plus the spare that the read of EOF needs.
	body := bytes.NewBuffer(make([]byte, 0, min(max(r.ContentLength, 0), maxPreallocatedBytes)+bytes.MinRead))
	if _, err := body.ReadFrom(http.MaxBytesReader(w, r.Body, maxRequestBytes)); err != nil {
		return req, err
	}

	err := json.Unmarshal(body.Bytes(), &req)

	return req, err
}

func (s *Server) dispatch(ctx context.Context, req *request, decodeErr error) (any, *rpcError) {
	switch {
	case decodeErr != nil && !errors.As(decodeErr, new(*json.UnmarshalTypeError)):
		return nil, &rpcError{Code: codeParseError, Message: decodeErr.Error()}
	case req.Method == "":
		return nil, &rpcError{Code: codeInvalidRequest, Message: "the request has no method"}
	case req.Method == methodClientVersion:
		return s.handleClientVersion()
	case req.Method != methodProve:
		return nil, &rpcError{Code: codeMethodNotFound, Message: fmt.Sprintf("the method %s does not exist", req.Method)}
	case decodeErr != nil:
		return nil, &rpcError{Code: codeInvalidParams, Message: "params[0] is not a valid payload object"}
	default:
		return s.handleProve(ctx, req.Params)
	}
}

// writeResponse streams the response. A write error means that the client went away, and nobody is left to tell.
func writeResponse(w http.ResponseWriter, resp *response) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleClientVersion() (any, *rpcError) {
	return s.config.ClientVersion, nil
}

func (s *Server) handleProve(ctx context.Context, params []provePayload) (any, *rpcError) {
	if len(params) == 0 {
		return nil, &rpcError{Code: codeInvalidParams, Message: "params[0] is required"}
	}

	payload := &params[0]
	if err := cmp.Or(payload.StatelessInput.check("statelessInput"), payload.ExpectedStatelessOutput.check("expectedStatelessOutput")); err != nil {
		return nil, &rpcError{Code: codeInvalidParams, Message: err.Error()}
	}

	logger := s.logger.With(slog.String("block_hash", payload.BlockHash))

	if !s.proofMu.TryLock() {
		logger.Info("waiting for the proof in flight")
		s.proofMu.Lock()
	}
	defer s.proofMu.Unlock()

	if err := ctx.Err(); err != nil {
		logger.Info("dropped the request", slog.Any("error", err))

		return nil, &rpcError{Code: codeServerError, Message: err.Error()}
	}

	input := payload.StatelessInput.bytes
	logger.Info("proving", slog.Int("input_bytes", len(input)))

	lastPhase := ""

	outcome, err := s.prover.Prove(ctx, input, s.config.Budget, func(phase string) {
		if phase != lastPhase {
			lastPhase = phase
			logger.Info("proof phase", slog.String("phase", phase))
		}
	})
	if err != nil {
		s.handleClusterError(ctx, logger, payload.BlockHash, err)

		return nil, &rpcError{Code: codeServerError, Message: err.Error()}
	}

	s.failedWarmups = 0

	logger.Info("proved",
		slog.Duration("proving_time", outcome.ProvingTime.Round(time.Millisecond)),
		slog.Duration("ready_wait", outcome.ReadyWait.Round(time.Millisecond)),
		slog.Duration("submit_wait", outcome.SubmitWait.Round(time.Millisecond)))

	matched := outputMatched(outcome.PublicValues, payload.ExpectedStatelessOutput.bytes)
	s.writeMetricLine(payload, outcome, matched)

	if matched {
		return payloadStatus{Status: "VALID"}, nil
	}

	return payloadStatus{
		Status:          "INVALID",
		ValidationError: "stateless output mismatch",
		StatelessOutput: "0x" + hex.EncodeToString(outcome.PublicValues),
	}, nil
}

// handleClusterError warms the cluster again inside the failed call, so the re-warm never counts in the time of
// a good test. Under OnClusterErrorFailRun it ends the server and aborts the call without an answer.
func (s *Server) handleClusterError(ctx context.Context, logger *slog.Logger, blockHash string, err error) {
	// A client that went away or a shutdown says nothing about the cluster's health.
	clusterFailed := ctx.Err() == nil
	if clusterFailed && s.config.OnClusterError == OnClusterErrorFailRun {
		s.fail(fmt.Errorf("proving %s: %w", blockHash, err))
		// The cancel drops each queued request when the proof lock opens.
		s.cancel()
		panic(http.ErrAbortHandler)
	}

	logger.Error("proof failed", slog.Any("error", err))

	if !clusterFailed {
		return
	}

	started := time.Now()

	if warmupErr := s.warmup(ctx); warmupErr != nil {
		logger.Error("warming the cluster again failed", slog.Any("error", warmupErr))

		// A client that went away or a shutdown during the re-warm says nothing about the cluster's health.
		if ctx.Err() != nil {
			return
		}

		s.failedWarmups++
		if s.failedWarmups == maxFailedWarmups {
			s.fail(fmt.Errorf("%d re-warms failed in a row: %w", maxFailedWarmups, warmupErr))
			s.cancel()
		}

		return
	}

	s.failedWarmups = 0

	logger.Info("warmed the cluster again", slog.Duration("duration", time.Since(started).Round(time.Second)))
}

// writeMetricLine writes the block line in one Write call, so that the line stays whole in the container log.
func (s *Server) writeMetricLine(payload *provePayload, outcome *prove.Outcome, matched bool) {
	gasUsed := parseQuantity(payload.GasUsed)

	var mgasPerSec float64
	if outcome.ProvingTime > 0 {
		mgasPerSec = float64(gasUsed) / 1e6 / outcome.ProvingTime.Seconds()
	}

	// Each value is finite, so Marshal cannot fail.
	line, _ := json.Marshal(metricLine{
		Block:                        metricBlock{Number: parseQuantity(payload.BlockNumber), Hash: payload.BlockHash, GasUsed: gasUsed},
		Timing:                       metricTiming{TotalMs: outcome.ProvingTime.Milliseconds()},
		Throughput:                   metricThroughput{MGasPerSec: mgasPerSec},
		StatelessInputSize:           len(payload.StatelessInput.bytes),
		ProvingTimeMs:                outcome.ProvingTime.Milliseconds(),
		ClusterReportedProvingTimeMs: outcome.Telemetry.ClusterTime.Milliseconds(),
		ProofSize:                    outcome.ProofBytes,
		OutputMatched:                matched,
		Pipeline:                     outcome.Telemetry.Pipeline,
	})
	_, _ = s.output.Write(append(line, '\n'))
}

// The fixed-size commitment holds the expected output and an all-zero tail.
func outputMatched(publicValues, expected []byte) bool {
	tail, ok := bytes.CutPrefix(publicValues, expected)

	return ok && len(bytes.TrimLeft(tail, "\x00")) == 0
}

// The metric fields are best effort, so a malformed quantity reads as zero.
func parseQuantity(value string) uint64 {
	if after, ok := strings.CutPrefix(value, "0x"); ok {
		parsed, _ := strconv.ParseUint(after, 16, 64)

		return parsed
	}

	parsed, _ := strconv.ParseUint(value, 10, 64)

	return parsed
}

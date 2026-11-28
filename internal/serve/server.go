// Package serve forwards benchmark requests to a proving cluster as a JSON-RPC server
// shaped like an execution client.
package serve

import (
	"bytes"
	"cmp"
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/han0110/provoor/internal/prove"
)

// warmupInput is the 60M gas PUSH28 block of execution-specs at tests-zkevm@v21.0.1.
// Its about 230 segments give a shard to each worker of a cluster up to that size.
//
//go:embed warmup-input.bin
var warmupInput []byte

// A guest that commits to another output did not run the warmup block.
var warmupOutput = mustHex("c26fa548f160616d5ad455673ec0775fba5c1453196f8c8825af28391fa53bcb0101000000000000000115")

type Prover interface {
	Prove(ctx context.Context, input []byte, budget time.Duration, phase func(string)) (*prove.Outcome, error)
}

// The mutex serialises proofs, so two callers cannot put two jobs on one cluster.
type Server struct {
	Prover        Prover
	ClientVersion string
	Budget        time.Duration
	FailRun       bool
	Out           io.Writer
	Exit          func(code int)

	mu    sync.Mutex
	outMu sync.Mutex
}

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
	BlockHash               string   `json:"blockHash"`
	BlockNumber             string   `json:"blockNumber"`
	GasUsed                 string   `json:"gasUsed"`
	StatelessInput          hexBytes `json:"statelessInput"`
	ExpectedStatelessOutput hexBytes `json:"expectedStatelessOutput"`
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
	ValidationError string `json:"validationError,omitempty"`
	StatelessOutput string `json:"statelessOutput,omitempty"`
}

// block, timing, and throughput reuse the block-log field names that the UI dashboards read.
type metricLine struct {
	Block                        metricBlock      `json:"block"`
	Timing                       metricTiming     `json:"timing"`
	Throughput                   metricThroughput `json:"throughput"`
	StatelessInputSize           int              `json:"statelessInputSize"`
	ProvingTimeMs                int64            `json:"provingTimeMs"`
	ClusterReportedProvingTimeMs int64            `json:"clusterReportedProvingTimeMs"`
	ProofSize                    int              `json:"proofSize"`
	OutputMatched                bool             `json:"outputMatched"`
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

// The port opens only after the warmup, so a readiness poll cannot race the first proof.
func (s *Server) Run(ctx context.Context, listen string) error {
	started := time.Now()
	if err := s.warmup(ctx); err != nil {
		return err
	}
	s.Logf("prover warmed in %s", time.Since(started).Round(time.Second))

	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	s.Logf("listening on %s", listener.Addr())
	server := &http.Server{
		Handler:           s.handler(),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	// Shutdown returns once the proof in flight has cancelled its job.
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
	return nil
}

func (s *Server) warmup(ctx context.Context) error {
	outcome, err := s.Prover.Prove(ctx, warmupInput, s.Budget, func(string) {})
	if err != nil {
		return fmt.Errorf("warming up the prover: %w", err)
	}
	if !outputMatched(outcome.PublicValues, warmupOutput) {
		return fmt.Errorf("the warmup block committed 0x%x, want 0x%x, so this guest does not compute it", outcome.PublicValues, warmupOutput)
	}
	return nil
}

func (s *Server) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req request
		// The buffer has the claimed size, up to 64 MiB, plus the spare that the read of EOF needs.
		body := bytes.NewBuffer(make([]byte, 0, min(max(r.ContentLength, 0), 64<<20)+bytes.MinRead))
		// A full read also lets net/http see a client that goes away and end the request context.
		_, err := body.ReadFrom(http.MaxBytesReader(w, r.Body, 257<<20))
		if err == nil {
			err = json.Unmarshal(body.Bytes(), &req)
		}
		resp := response{JSONRPC: "2.0", ID: req.ID}
		switch {
		case err != nil && !errors.As(err, new(*json.UnmarshalTypeError)):
			resp.Error = &rpcError{Code: -32700, Message: err.Error()}
		case req.Method == "":
			resp.Error = &rpcError{Code: -32600, Message: "the request has no method"}
		case req.Method == "web3_clientVersion":
			resp.Result = s.ClientVersion
		case req.Method != "engine_proveStatelessValidator":
			resp.Error = &rpcError{Code: -32601, Message: fmt.Sprintf("the method %s does not exist", req.Method)}
		case err != nil:
			resp.Error = &rpcError{Code: -32602, Message: "params[0] is not a valid payload object"}
		default:
			resp.Result, resp.Error = s.prove(r.Context(), req.Params)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
}

func (s *Server) prove(ctx context.Context, params []provePayload) (any, *rpcError) {
	if len(params) == 0 {
		return nil, &rpcError{Code: -32602, Message: "params[0] is required"}
	}
	payload := params[0]
	if err := cmp.Or(payload.StatelessInput.check("statelessInput"), payload.ExpectedStatelessOutput.check("expectedStatelessOutput")); err != nil {
		return nil, &rpcError{Code: -32602, Message: err.Error()}
	}
	hash, input := payload.BlockHash, payload.StatelessInput.bytes

	if !s.mu.TryLock() {
		s.Logf("proving %s waits for the proof in flight", hash)
		s.mu.Lock()
	}
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		s.Logf("dropping %s after %v", hash, err)
		return nil, &rpcError{Code: -32000, Message: err.Error()}
	}

	s.Logf("proving %s (%d input bytes)", hash, len(input))
	lastPhase := ""
	outcome, err := s.Prover.Prove(ctx, input, s.Budget, func(phase string) {
		if phase != lastPhase {
			lastPhase = phase
			s.Logf("proving %s phase %s", hash, phase)
		}
	})
	if err != nil {
		s.Logf("proving %s failed: %v", hash, err)
		// A client that went away or a shutdown says nothing about the cluster's health.
		if ctx.Err() == nil {
			if s.FailRun {
				s.Exit(1)
			}
			started := time.Now()
			if _, err := s.Prover.Prove(ctx, warmupInput, s.Budget, func(string) {}); err != nil {
				s.Logf("warming the cluster again after %s failed: %v", hash, err)
			} else {
				s.Logf("warmed the cluster again in %s after the failure of %s", time.Since(started).Round(time.Second), hash)
			}
		}
		return nil, &rpcError{Code: -32000, Message: err.Error()}
	}
	s.Logf("proved %s in %s, ready wait %s, submit wait %s", hash, outcome.ProvingTime.Round(time.Millisecond),
		outcome.ReadyWait.Round(time.Millisecond), outcome.SubmitWait.Round(time.Millisecond))

	matched := outputMatched(outcome.PublicValues, payload.ExpectedStatelessOutput.bytes)
	s.printMetric(payload, outcome, matched)
	if matched {
		return payloadStatus{Status: "VALID"}, nil
	}
	return payloadStatus{
		Status:          "INVALID",
		ValidationError: "stateless output mismatch",
		StatelessOutput: "0x" + hex.EncodeToString(outcome.PublicValues),
	}, nil
}

func (s *Server) printMetric(payload provePayload, outcome *prove.Outcome, matched bool) {
	gasUsed := parseQuantity(payload.GasUsed)
	var mgasPerSec float64
	if outcome.ProvingTime > 0 {
		mgasPerSec = float64(gasUsed) / 1e6 / outcome.ProvingTime.Seconds()
	}
	encoded, _ := json.Marshal(metricLine{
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
	s.Logf("%s", encoded)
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

func mustHex(text string) []byte {
	decoded, err := hex.DecodeString(text)
	if err != nil {
		panic(err)
	}
	return decoded
}

// A metric line can exceed an atomic pipe write, and waiting requests log outside the proof mutex.
func (s *Server) Logf(format string, args ...any) {
	s.outMu.Lock()
	defer s.outMu.Unlock()
	fmt.Fprintf(s.Out, format+"\n", args...)
}

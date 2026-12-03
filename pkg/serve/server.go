// Package serve forwards benchmark requests to a proving cluster as a JSON-RPC server shaped like an execution client.
package serve

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/han0110/provoor/pkg/prove"
)

// readHeaderTimeout is the only timeout, since a call lasts up to two budgets and benchmarkoor sets none.
const readHeaderTimeout = 10 * time.Second

const (
	// OnClusterErrorFailTest answers a cluster failure with an error and serves the next request.
	OnClusterErrorFailTest = "fail-test"
	// OnClusterErrorFailRun ends the server at a cluster failure and gives no answer to the failed call.
	OnClusterErrorFailRun = "fail-run"
)

// warmupInput is the 60M gas PUSH28 block of execution-specs at tests-zkevm-benchmark@v21.0.7.
// Its about 230 segments give a shard to each worker of a cluster up to that size.
//
//go:embed warmup-input.bin
var warmupInput []byte

// A guest that commits to another output did not run the warmup block.
var warmupOutput = mustHex("03ec69a8f9275e2b95cce7a3e39a2d3fb7c6f8f31ef54d192aa94c1d00d5dbd90101000000000000000115")

// Prover proves one input on the cluster.
type Prover interface {
	Prove(ctx context.Context, input []byte, budget time.Duration, phase func(string)) (*prove.Outcome, error)
}

// Config holds the settings that the flags of serve give.
type Config struct {
	Listen         string
	Budget         time.Duration
	OnClusterError string
	ClientVersion  string
}

// Validate checks each setting, so that a bad flag fails before the cluster dial and the warmup.
func (c Config) Validate() error {
	if c.OnClusterError != OnClusterErrorFailTest && c.OnClusterError != OnClusterErrorFailRun {
		return fmt.Errorf("on-cluster-error %q is not fail-test or fail-run", c.OnClusterError)
	}

	if c.Budget <= 0 {
		return fmt.Errorf("timeout %s is not positive, pass a duration such as %s", c.Budget, prove.DefaultBudget)
	}

	// An empty address listens on a free port.
	if _, _, err := net.SplitHostPort(c.Listen); c.Listen != "" && err != nil {
		return fmt.Errorf("listen %q is not an address such as :8551: %w", c.Listen, err)
	}

	return nil
}

// Server answers the JSON-RPC calls of benchmarkoor like an execution client and proves each block on the cluster.
type Server struct {
	logger *slog.Logger
	prover Prover
	config Config
	output io.Writer // takes the block line of each proved block
	failed chan error

	// proofMu serializes proofs, so two callers cannot put two jobs on one cluster.
	proofMu sync.Mutex
	// failedWarmups counts the failed re-warms in a row. proofMu guards it.
	failedWarmups int

	httpServer *http.Server
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

// NewServer returns a server that proves on prover and writes the block line of each proved block to output.
// The handler of logger must write to the same Output. The caller validates config first.
func NewServer(logger *slog.Logger, prover Prover, config Config, output io.Writer) *Server {
	return &Server{
		logger: logger.With(slog.String("component", "serve")),
		prover: prover,
		config: config,
		output: output,
		cancel: func() {},
		failed: make(chan error, 1),
	}
}

// Start proves the warmup block, binds the listen address, and serves in a goroutine. The port opens only
// after the warmup, so a readiness poll cannot race the first proof. The end of ctx cancels the proof in flight.
func (s *Server) Start(ctx context.Context) error {
	started := time.Now()

	if err := s.warmup(ctx); err != nil {
		return err
	}

	s.logger.Info("prover warmed", slog.Duration("duration", time.Since(started).Round(time.Second)))

	listener, err := net.Listen("tcp", s.config.Listen)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", s.config.Listen, err)
	}

	serveCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.httpServer = &http.Server{
		Handler:           http.HandlerFunc(s.handleRPC),
		ReadHeaderTimeout: readHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return serveCtx },
		ErrorLog:          slog.NewLogLogger(s.logger.Handler(), slog.LevelError),
	}

	s.logger.Info("listening", slog.String("address", listener.Addr().String()))

	s.wg.Add(1)

	go func() {
		defer s.wg.Done()

		if serveErr := s.httpServer.Serve(listener); !errors.Is(serveErr, http.ErrServerClosed) {
			s.fail(fmt.Errorf("serving on %s: %w", listener.Addr(), serveErr))
		}
	}()

	return nil
}

// Failed returns a channel that receives the error that ends the server early, a serve error, a cluster
// failure under OnClusterErrorFailRun, or maxFailedWarmups failed re-warms in a row.
func (s *Server) Failed() <-chan error {
	return s.failed
}

// Stop cancels the proof in flight, which cancels its job, and waits within ctx for each call to return.
// It follows a Start that returned nil.
func (s *Server) Stop(ctx context.Context) error {
	s.cancel()

	err := s.httpServer.Shutdown(ctx)
	if err != nil {
		_ = s.httpServer.Close()
	}

	s.wg.Wait()

	if err != nil {
		return fmt.Errorf("shutting down the server: %w", err)
	}

	return nil
}

// fail keeps only the first error, since the first error ends the run.
func (s *Server) fail(err error) {
	select {
	case s.failed <- err:
	default:
	}
}

func (s *Server) warmup(ctx context.Context) error {
	outcome, err := s.prover.Prove(ctx, warmupInput, s.config.Budget, func(string) {})
	if err != nil {
		return fmt.Errorf("warming up the prover: %w", err)
	}

	if !outputMatched(outcome.PublicValues, warmupOutput) {
		return fmt.Errorf("the warmup block committed 0x%x, want 0x%x, so this guest does not compute it", outcome.PublicValues, warmupOutput)
	}

	return nil
}

func mustHex(text string) []byte {
	decoded, err := hex.DecodeString(text)
	if err != nil {
		panic(err)
	}

	return decoded
}

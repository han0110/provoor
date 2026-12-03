package serve

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/han0110/provoor/pkg/prove"
)

// fakeProver applies err to the first proof only when recovers is set. With blocking, each proof waits for
// release or for the end of its context, which returns err if set.
type fakeProver struct {
	publicValues []byte
	err          error
	recovers     bool
	phases       []string
	pipeline     *prove.Pipeline
	blocking     bool
	release      chan struct{}

	mu       sync.Mutex
	inputs   [][]byte
	contexts []context.Context
	budgets  []time.Duration
	returned int
}

func (p *fakeProver) Prove(ctx context.Context, input []byte, budget time.Duration, phase func(string)) (*prove.Outcome, error) {
	p.mu.Lock()
	p.inputs = append(p.inputs, input)
	p.contexts = append(p.contexts, ctx)
	p.budgets = append(p.budgets, budget)
	calls := len(p.inputs)

	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.returned++
		p.mu.Unlock()
	}()

	if p.blocking {
		select {
		case <-p.release:
		case <-ctx.Done():
			return nil, cmp.Or(p.err, ctx.Err())
		}
	}

	if p.err != nil && (!p.recovers || calls == 1) {
		return nil, p.err
	}

	for _, name := range p.phases {
		phase(name)
	}

	return &prove.Outcome{
		PublicValues: p.publicValues,
		ProofBytes:   316119,
		ReadyWait:    2400 * time.Microsecond,
		SubmitWait:   1500*time.Millisecond + 400*time.Microsecond,
		ProvingTime:  1234567891 * time.Nanosecond,
		Telemetry:    prove.Telemetry{ClusterTime: 4011 * time.Millisecond, Pipeline: p.pipeline},
	}, nil
}

// state returns the inputs and the contexts of the proofs so far, and the count of the proofs that returned.
func (p *fakeProver) state() ([][]byte, []context.Context, int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return slices.Clone(p.inputs), slices.Clone(p.contexts), p.returned
}

type syncBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *syncBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buffer.Write(data)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buffer.String()
}

// writeRecorder keeps each Write call apart, so a test sees whether a line came in one call.
type writeRecorder struct {
	mu     sync.Mutex
	writes []string
}

func (w *writeRecorder) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.writes = append(w.writes, string(data))

	return len(data), nil
}

// commitment returns fixed-size public values carrying output in the prefix.
func commitment(output []byte) []byte {
	publicValues := make([]byte, 256)
	copy(publicValues, output)

	return publicValues
}

// newServer returns a server that logs to logs without the time and writes block lines to a fresh recorder.
func newServer(prover Prover, logs io.Writer, config Config) (*Server, *writeRecorder) {
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{ReplaceAttr: func(groups []string, attr slog.Attr) slog.Attr {
		if attr.Key == slog.TimeKey && len(groups) == 0 {
			return slog.Attr{}
		}

		return attr
	}}))
	stdout := &writeRecorder{}
	server := NewServer(logger, prover, cmp.Or(config, testConfig), stdout)

	return server, stdout
}

var testConfig = Config{
	Listen:         "127.0.0.1:0",
	Budget:         time.Minute,
	OnClusterError: OnClusterErrorFailTest,
	ClientVersion:  "stateless-validator-fake-guest",
}

func failRunConfig() Config {
	config := testConfig
	config.OnClusterError = OnClusterErrorFailRun

	return config
}

func postReader(t *testing.T, server *Server, body io.Reader) map[string]any {
	t.Helper()

	recorder := httptest.NewRecorder()
	server.handleRPC(recorder, httptest.NewRequest(http.MethodPost, "/", body))

	var decoded map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("response %q: %v", recorder.Body.String(), err)
	}

	return decoded
}

func post(t *testing.T, server *Server, body string) map[string]any {
	t.Helper()

	return postReader(t, server, strings.NewReader(body))
}

// proveRequestWith returns a prove request of block 0xabc123 with the fields of overrides replaced.
func proveRequestWith(overrides map[string]string) string {
	fields := map[string]string{
		"blockHash":               "0xabc123",
		"blockNumber":             "0x1",
		"gasUsed":                 "0x3938700",
		"statelessInput":          "0x150102",
		"expectedStatelessOutput": "0x01020304",
	}
	maps.Copy(fields, overrides)
	encoded, _ := json.Marshal(fields)

	return `{"jsonrpc":"2.0","method":"engine_proveStatelessValidator","params":[` + string(encoded) + `],"id":7}`
}

func proveRequest(output []byte) string {
	return proveRequestWith(map[string]string{"expectedStatelessOutput": "0x" + hex.EncodeToString(output)})
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()

	for deadline := time.Now().Add(5 * time.Second); !condition(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func rpcCode(resp map[string]any) any {
	rpcErr, _ := resp["error"].(map[string]any)

	return rpcErr["code"]
}

func TestConfigValidate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{name: "valid", change: func(*Config) {}},
		{name: "fail-run", change: func(c *Config) { c.OnClusterError = OnClusterErrorFailRun }},
		{name: "unknown mode", change: func(c *Config) { c.OnClusterError = "retry" }, want: `on-cluster-error "retry" is not fail-test or fail-run`},
		{name: "zero budget", change: func(c *Config) { c.Budget = 0 }, want: "timeout 0s is not positive"},
		{name: "listen without a port", change: func(c *Config) { c.Listen = "8551" }, want: `listen "8551" is not an address`},
		{name: "empty listen", change: func(c *Config) { c.Listen = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig
			tc.change(&config)

			err := config.Validate()
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("Validate = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestWarmup(t *testing.T) {
	errDown := errors.New("down")

	for _, tc := range []struct {
		prover  *fakeProver
		wantErr error
		want    string
	}{
		{prover: &fakeProver{publicValues: commitment(warmupOutput)}},
		// A guest built for another input format commits to an error at once and warms no worker.
		{prover: &fakeProver{publicValues: commitment([]byte{9})}, want: "does not compute it"},
		{prover: &fakeProver{err: errDown}, wantErr: errDown, want: "warming up the prover"},
	} {
		config := testConfig
		config.Budget = 3 * time.Minute
		server, _ := newServer(tc.prover, &bytes.Buffer{}, config)

		err := server.warmup(t.Context())
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("Warmup = %v, want %q", err, tc.want)
		}

		if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
			t.Errorf("Warmup = %v, want it to wrap %v", err, tc.wantErr)
		}

		if !slices.Equal(tc.prover.budgets, []time.Duration{config.Budget}) {
			t.Errorf("budgets = %v, want the server budget", tc.prover.budgets)
		}
	}
}

// The block line comes in one Write call, and a failed proof warms the cluster again inside the call.
func TestProve(t *testing.T) {
	expected := []byte{1, 2, 3, 4}

	provedLogs := `level=INFO msg=proving component=serve block_hash=0xabc123 input_bytes=3
level=INFO msg=proved component=serve block_hash=0xabc123 proving_time=1.235s ready_wait=2ms submit_wait=1.5s
`

	pipeline := &prove.Pipeline{
		SchemaVersion: 1,
		Kinds:         []prove.TaskKind{{Name: "segment", Label: "Segment", Phase: prove.PhaseBase}},
		Breakdown:     []string{"Trace Gen"},
		Workers:       []prove.Worker{{Name: "worker_0", Node: "node1"}},
		Tasks:         []prove.Task{{ID: "24", StartMs: 1015, DurationMs: 1100, Breakdown: [][2]int64{{0, 40}}}},
	}
	for _, tc := range []struct {
		name     string
		prover   *fakeProver
		request  string
		proofs   int
		response string
		logs     string
		stdout   []string
	}{
		{
			name:     "valid",
			prover:   &fakeProver{publicValues: commitment(expected), phases: []string{"queued", "prove", "prove", "recurse"}, pipeline: pipeline},
			request:  proveRequest(expected),
			proofs:   1,
			response: `{"jsonrpc":"2.0","id":7,"result":{"status":"VALID"}}`,
			logs: `level=INFO msg=proving component=serve block_hash=0xabc123 input_bytes=3
level=INFO msg="proof phase" component=serve block_hash=0xabc123 phase=queued
level=INFO msg="proof phase" component=serve block_hash=0xabc123 phase=prove
level=INFO msg="proof phase" component=serve block_hash=0xabc123 phase=recurse
level=INFO msg=proved component=serve block_hash=0xabc123 proving_time=1.235s ready_wait=2ms submit_wait=1.5s
`,
			stdout: []string{`{"block":{"number":1,"hash":"0xabc123","gas_used":60000000},"timing":{"total_ms":1234},"throughput":{"mgas_per_sec":48.600000402894004},"statelessInputSize":3,"provingTimeMs":1234,"clusterReportedProvingTimeMs":4011,"proofSize":316119,"outputMatched":true,"pipeline":{"schemaVersion":1,"kinds":[{"name":"segment","label":"Segment","legend":"","row":"","phase":"base"}],"breakdown":["Trace Gen"],"workers":[{"name":"worker_0","node":"node1"}],"tasks":[[0,0,"24",1015,1100,[[0,40]]]]}}
`},
		},
		{
			name:     "mismatch",
			prover:   &fakeProver{publicValues: commitment([]byte{9, 9, 9})},
			request:  proveRequest([]byte{1, 2, 3}),
			proofs:   1,
			response: `{"jsonrpc":"2.0","id":7,"result":{"status":"INVALID","validationError":"stateless output mismatch","statelessOutput":"0x` + hex.EncodeToString(commitment([]byte{9, 9, 9})) + `"}}`,
			logs:     provedLogs,
			stdout: []string{`{"block":{"number":1,"hash":"0xabc123","gas_used":60000000},"timing":{"total_ms":1234},"throughput":{"mgas_per_sec":48.600000402894004},"statelessInputSize":3,"provingTimeMs":1234,"clusterReportedProvingTimeMs":4011,"proofSize":316119,"outputMatched":false}
`},
		},
		{
			name:     "nonzero tail",
			prover:   &fakeProver{publicValues: commitment([]byte{1, 2, 3})},
			request:  proveRequest([]byte{1, 2}),
			proofs:   1,
			response: `{"jsonrpc":"2.0","id":7,"result":{"status":"INVALID","validationError":"stateless output mismatch","statelessOutput":"0x` + hex.EncodeToString(commitment([]byte{1, 2, 3})) + `"}}`,
			logs:     provedLogs,
			stdout: []string{`{"block":{"number":1,"hash":"0xabc123","gas_used":60000000},"timing":{"total_ms":1234},"throughput":{"mgas_per_sec":48.600000402894004},"statelessInputSize":3,"provingTimeMs":1234,"clusterReportedProvingTimeMs":4011,"proofSize":316119,"outputMatched":false}
`},
		},
		{
			name:     "non-canonical quantities",
			prover:   &fakeProver{publicValues: commitment(expected)},
			request:  proveRequestWith(map[string]string{"blockNumber": "0x00", "gasUsed": ""}),
			proofs:   1,
			response: `{"jsonrpc":"2.0","id":7,"result":{"status":"VALID"}}`,
			logs:     provedLogs,
			stdout: []string{`{"block":{"number":0,"hash":"0xabc123","gas_used":0},"timing":{"total_ms":1234},"throughput":{"mgas_per_sec":0},"statelessInputSize":3,"provingTimeMs":1234,"clusterReportedProvingTimeMs":4011,"proofSize":316119,"outputMatched":true}
`},
		},
		{
			name:     "cluster error",
			prover:   &fakeProver{err: errors.New("cluster unavailable: down")},
			request:  proveRequest([]byte{1}),
			proofs:   2,
			response: `{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"cluster unavailable: down"}}`,
			logs: `level=INFO msg=proving component=serve block_hash=0xabc123 input_bytes=3
level=ERROR msg="proof failed" component=serve block_hash=0xabc123 error="cluster unavailable: down"
level=ERROR msg="warming the cluster again failed" component=serve block_hash=0xabc123 error="warming up the prover: cluster unavailable: down"
`,
		},
		{
			name:     "cluster error and a good warmup",
			prover:   &fakeProver{publicValues: commitment(warmupOutput), err: errors.New("connection dropped"), recovers: true},
			request:  proveRequest([]byte{1}),
			proofs:   2,
			response: `{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"connection dropped"}}`,
			logs: `level=INFO msg=proving component=serve block_hash=0xabc123 input_bytes=3
level=ERROR msg="proof failed" component=serve block_hash=0xabc123 error="connection dropped"
level=INFO msg="warmed the cluster again" component=serve block_hash=0xabc123 duration=0s
`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := &bytes.Buffer{}
			config := testConfig
			config.Budget = 3 * time.Minute
			server, stdout := newServer(tc.prover, logs, config)
			recorder := httptest.NewRecorder()
			server.handleRPC(recorder, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.request)))

			if got := strings.TrimSpace(recorder.Body.String()); got != tc.response {
				t.Errorf("response = %s, want %s", got, tc.response)
			}

			if logs.String() != tc.logs {
				t.Errorf("logs = %q, want %q", logs.String(), tc.logs)
			}

			if !slices.Equal(stdout.writes, tc.stdout) {
				t.Errorf("stdout writes = %q, want %q", stdout.writes, tc.stdout)
			}

			inputs, _, _ := tc.prover.state()
			if len(inputs) != tc.proofs || len(inputs) == 2 && !bytes.Equal(inputs[1], warmupInput) {
				t.Errorf("proved %d inputs, want %d and the warmup block after a failure", len(inputs), tc.proofs)
			}

			if !slices.Equal(tc.prover.budgets, slices.Repeat([]time.Duration{config.Budget}, tc.proofs)) {
				t.Errorf("budgets = %v, want the server budget for each proof", tc.prover.budgets)
			}
		})
	}
}

// A cluster failure under fail-run ends the server before the warmup and gives the failed call no answer.
func TestProveClusterErrorFailsRun(t *testing.T) {
	errDown := errors.New("down")
	prover := &fakeProver{err: errDown}
	server, _ := newServer(prover, &bytes.Buffer{}, failRunConfig())
	recorder := httptest.NewRecorder()

	func() {
		defer func() {
			// net/http compares the panic value with ==, so the test does too.
			if recovered := recover(); recovered != http.ErrAbortHandler {
				t.Errorf("handler panicked with %v, want http.ErrAbortHandler", recovered)
			}
		}()

		server.handleRPC(recorder, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(proveRequest([]byte{1}))))
	}()

	select {
	case err := <-server.Failed():
		if !errors.Is(err, errDown) || !strings.Contains(err.Error(), "0xabc123") {
			t.Errorf("Failed = %v, want the cluster error of block 0xabc123", err)
		}
	default:
		t.Error("the server did not fail")
	}

	if recorder.Body.Len() != 0 {
		t.Errorf("response %q, want none", recorder.Body.String())
	}

	if inputs, _, _ := prover.state(); len(inputs) != 1 {
		t.Errorf("proved %d inputs, want the failure before the warmup", len(inputs))
	}

	if !server.proofMu.TryLock() {
		t.Error("the abort left the proof mutex locked")
	}
}

// A cluster that fails maxFailedWarmups re-warms in a row ends the run under fail-test too, so a stuck cluster
// cannot fail each later test at the proof timeout.
func TestFailedWarmupsInARowFailRun(t *testing.T) {
	errDown := errors.New("down")
	server, _ := newServer(&fakeProver{err: errDown}, &bytes.Buffer{}, testConfig)

	for call := 1; call <= maxFailedWarmups; call++ {
		if resp := post(t, server, proveRequest([]byte{1})); rpcCode(resp) != float64(codeServerError) {
			t.Fatalf("call %d answered %v, want a server error", call, resp)
		}

		select {
		case err := <-server.Failed():
			if call < maxFailedWarmups || !errors.Is(err, errDown) {
				t.Fatalf("call %d failed the run with %v", call, err)
			}
		default:
			if call == maxFailedWarmups {
				t.Fatal("the server did not fail")
			}
		}
	}
}

// proverFunc proves with a function, for a test that needs another answer for each input.
type proverFunc func(ctx context.Context, input []byte) (*prove.Outcome, error)

func (f proverFunc) Prove(ctx context.Context, input []byte, _ time.Duration, _ func(string)) (*prove.Outcome, error) {
	return f(ctx, input)
}

// Only a re-warm that the cluster fails counts, and a proved block ends the streak.
func TestFailedWarmupStreak(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	canceled := proverFunc(func(_ context.Context, input []byte) (*prove.Outcome, error) {
		if bytes.Equal(input, warmupInput) {
			cancel()
		}

		return nil, errors.New("down")
	})

	server, _ := newServer(canceled, &bytes.Buffer{}, testConfig)
	server.failedWarmups = maxFailedWarmups - 1
	server.handleRPC(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader(proveRequest([]byte{1}))).WithContext(ctx))

	select {
	case err := <-server.Failed():
		t.Errorf("a canceled re-warm failed the run with %v", err)
	default:
	}

	server, _ = newServer(&fakeProver{publicValues: commitment([]byte{1})}, &bytes.Buffer{}, testConfig)
	server.failedWarmups = maxFailedWarmups - 1
	post(t, server, proveRequest([]byte{1}))

	if server.failedWarmups != 0 {
		t.Errorf("failedWarmups = %d after a proved block, want 0", server.failedWarmups)
	}
}

// A request that waits for the proof lock under fail-run must not prove after the failure.
func TestFailRunDropsQueuedRequest(t *testing.T) {
	prover := &fakeProver{err: errors.New("down")}
	server, _ := newServer(prover, &bytes.Buffer{}, failRunConfig())

	var serveCtx context.Context

	serveCtx, server.cancel = context.WithCancel(t.Context())

	func() {
		defer func() { _ = recover() }()

		server.handleRPC(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader(proveRequest([]byte{1}))))
	}()

	recorder := httptest.NewRecorder()
	server.handleRPC(recorder, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(proveRequest([]byte{2}))).WithContext(serveCtx))

	if inputs, _, _ := prover.state(); len(inputs) != 1 || !strings.Contains(recorder.Body.String(), "context canceled") {
		t.Errorf("proved %d inputs and answered %q, want one input and a canceled call", len(inputs), recorder.Body.String())
	}
}

// A client that went away never counts as a cluster failure, whatever the backend returns, and costs no warmup.
func TestProveClientDisconnectDoesNotFailRun(t *testing.T) {
	prover := &fakeProver{err: errors.New("prove job 7 timed out"), blocking: true}
	server, _ := newServer(prover, &bytes.Buffer{}, failRunConfig())

	ctx, cancel := context.WithCancel(t.Context())
	request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(proveRequest([]byte{1}))).WithContext(ctx)
	served := make(chan struct{})

	go func() { server.handleRPC(httptest.NewRecorder(), request); close(served) }()

	waitFor(t, "the proof", func() bool {
		inputs, _, _ := prover.state()

		return len(inputs) == 1
	})
	cancel()
	<-served

	if inputs, _, _ := prover.state(); len(inputs) != 1 {
		t.Errorf("proved %d inputs, want no warmup for a client that went away", len(inputs))
	}

	select {
	case err := <-server.Failed():
		t.Errorf("Failed = %v, want no failure for a client that went away", err)
	default:
	}
}

// Requests that need no proof get an answer while a proof holds the mutex, and a waiter whose context ends never proves.
func TestRequestsDuringAProof(t *testing.T) {
	expected := []byte{1, 2, 3, 4}
	prover := &fakeProver{publicValues: commitment(expected), blocking: true, release: make(chan struct{})}
	logs := &syncBuffer{}
	server, _ := newServer(prover, logs, Config{})

	answers := make(chan map[string]any, 2)
	go func() { answers <- post(t, server, proveRequest(expected)) }()

	waitFor(t, "the proof", func() bool {
		inputs, _, _ := prover.state()

		return len(inputs) == 1
	})

	oversized := io.MultiReader(
		strings.NewReader(`{"jsonrpc":"2.0","id":5,"method":"engine_proveStatelessValidator","params":[{"statelessInput":"0x`),
		io.LimitReader(zeros{}, maxRequestBytes),
	)
	for _, tc := range []struct {
		name   string
		body   io.Reader
		code   any
		id     any
		result any
	}{
		{"client version", strings.NewReader(`{"jsonrpc":"2.0","method":"web3_clientVersion","params":[],"id":1}`), nil, float64(1), "stateless-validator-fake-guest"},
		{"unknown method", strings.NewReader(`{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["latest",false],"id":1}`), float64(-32601), float64(1), nil},
		{"unknown method with object params", strings.NewReader(`{"jsonrpc":"2.0","method":"engine_newPayloadV5","params":{},"id":1}`), float64(-32601), float64(1), nil},
		{"bad JSON", strings.NewReader(`{`), float64(-32700), nil, nil},
		{"no params", strings.NewReader(`{"jsonrpc":"2.0","method":"engine_proveStatelessValidator","params":[],"id":1}`), float64(-32602), float64(1), nil},
		{"params not an object", strings.NewReader(`{"jsonrpc":"2.0","method":"engine_proveStatelessValidator","params":["latest"],"id":1}`), float64(-32602), float64(1), nil},
		{"bad hex before the id", strings.NewReader(`{"params":[{"statelessInput":"0xzz","expectedStatelessOutput":"0x"}],"method":"engine_proveStatelessValidator","id":2}`), float64(-32602), float64(2), nil},
		{"no 0x prefix", strings.NewReader(`{"params":[{"statelessInput":"0x01","expectedStatelessOutput":"01"}],"method":"engine_proveStatelessValidator","id":3}`), float64(-32602), float64(3), nil},
		{"not a string", strings.NewReader(`{"params":[{"statelessInput":1,"expectedStatelessOutput":"0x"}],"method":"engine_proveStatelessValidator","id":4}`), float64(-32602), float64(4), nil},
		{"missing output", strings.NewReader(`{"params":[{"statelessInput":"0x01"}],"method":"engine_proveStatelessValidator","id":5}`), float64(-32602), float64(5), nil},
		{"odd-length hex", strings.NewReader(`{"params":[{"statelessInput":"0x123","expectedStatelessOutput":"0x"}],"method":"engine_proveStatelessValidator","id":6}`), float64(-32602), float64(6), nil},
		{"empty body", strings.NewReader(``), float64(-32700), nil, nil},
		{"array body", strings.NewReader(`[{"method":"web3_clientVersion","id":1}]`), float64(-32600), nil, nil},
		{"string body", strings.NewReader(`"x"`), float64(-32600), nil, nil},
		{"number body", strings.NewReader(`1`), float64(-32600), nil, nil},
		{"body over the limit", oversized, float64(-32700), nil, nil},
	} {
		if resp := postReader(t, server, tc.body); rpcCode(resp) != tc.code || resp["id"] != tc.id || resp["result"] != tc.result {
			t.Errorf("%s: response = %v, want code %v, id %v, and result %v", tc.name, resp, tc.code, tc.id, tc.result)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	dropped := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(proveRequestWith(map[string]string{"blockHash": "0xdef456"}))).WithContext(ctx)
	recorder := httptest.NewRecorder()
	waited := make(chan struct{})

	go func() { server.handleRPC(recorder, dropped); close(waited) }()

	waitFor(t, "the waiting line", func() bool {
		return strings.Contains(logs.String(), `msg="waiting for the proof in flight" component=serve block_hash=0xdef456`)
	})
	cancel()

	go func() { answers <- post(t, server, proveRequest(expected)) }()

	waitFor(t, "the waiting line", func() bool {
		return strings.Contains(logs.String(), `msg="waiting for the proof in flight" component=serve block_hash=0xabc123`)
	})

	for range 2 {
		prover.release <- struct{}{}

		select {
		case answer := <-answers:
			if result, _ := answer["result"].(map[string]any); result["status"] != "VALID" {
				t.Errorf("result = %v, want VALID", result)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no answer within 5 s, so the dropped request took a proof")
		}
	}

	<-waited

	var resp map[string]any

	_ = json.Unmarshal(recorder.Body.Bytes(), &resp)
	if rpcErr, _ := resp["error"].(map[string]any); rpcErr["code"] != float64(-32000) || rpcErr["message"] != "context canceled" {
		t.Errorf("response = %v, want the context error", resp)
	}

	if inputs, _, _ := prover.state(); len(inputs) != 2 {
		t.Errorf("proved %d inputs, want the two proofs alone", len(inputs))
	}

	if text := logs.String(); strings.Count(text, "0xdef456") != 2 ||
		!strings.Contains(text, "level=INFO msg=\"dropped the request\" component=serve block_hash=0xdef456 error=\"context canceled\"\n") {
		t.Errorf("logs %q, want the waiting line and the dropping line alone", text)
	}
}

type zeros struct{}

func (zeros) Read(buffer []byte) (int, error) {
	for i := range buffer {
		buffer[i] = '0'
	}

	return len(buffer), nil
}

// The port opens after the warmup, and Stop alone cancels the proof in flight without a re-warm.
func TestStartStop(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	address := listener.Addr().String()
	_ = listener.Close()
	prover := &fakeProver{publicValues: commitment(warmupOutput), blocking: true, release: make(chan struct{})}
	logs := &syncBuffer{}
	config := failRunConfig()
	config.Listen = address
	server, _ := newServer(prover, logs, config)

	started := make(chan error)
	go func() { started <- server.Start(t.Context()) }()

	waitFor(t, "the warmup", func() bool {
		inputs, _, _ := prover.state()

		return len(inputs) == 1
	})

	if conn, err := net.Dial("tcp", address); err == nil {
		_ = conn.Close()

		t.Error("the port accepts a connection before the warmup returned")
	}

	prover.release <- struct{}{}

	if err := <-started; err != nil {
		t.Fatalf("Start = %v", err)
	}

	if text, want := logs.String(), "level=INFO msg=\"prover warmed\" component=serve duration=0s\nlevel=INFO msg=listening component=serve address="+address+"\n"; text != want {
		t.Errorf("logs %q, want %q", text, want)
	}

	answered := make(chan map[string]any)

	go func() {
		resp, err := http.Post("http://"+address, "application/json", strings.NewReader(proveRequest([]byte{1})))
		if err != nil {
			t.Error(err)

			answered <- nil

			return
		}
		defer func() { _ = resp.Body.Close() }()

		var decoded map[string]any

		_ = json.NewDecoder(resp.Body).Decode(&decoded)
		answered <- decoded
	}()

	waitFor(t, "the proof", func() bool {
		inputs, _, _ := prover.state()

		return len(inputs) == 2
	})

	stopping := time.Now()

	stopCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	if err := server.Stop(stopCtx); err != nil || time.Since(stopping) > time.Second {
		t.Errorf("Stop = %v after %s, want nil inside 1s", err, time.Since(stopping))
	}

	inputs, contexts, returned := prover.state()
	if contexts[1].Err() == nil || returned != 2 || len(inputs) != 2 {
		t.Errorf("proof context error = %v, returned proofs %d, inputs %d, want a cancelled proof that returned and no re-warm", contexts[1].Err(), returned, len(inputs))
	}

	if resp := <-answered; rpcCode(resp) != float64(-32000) {
		t.Errorf("response = %v, want the cancelled proof answered", resp)
	}

	select {
	case err := <-server.Failed():
		t.Errorf("Failed = %v, want no failure at a shutdown", err)
	default:
	}
}

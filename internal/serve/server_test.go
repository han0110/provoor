package serve

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/han0110/provoor/internal/prove"
)

// fakeProver answers with fixed public values or a fixed error, and recovers
// applies err to the first proof only. With blocking set, each proof waits for
// one value on release or for the end of its context, which returns err if set.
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

func (p *fakeProver) state() (inputs [][]byte, contexts []context.Context, returned int) {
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

// commitment returns fixed-size public values carrying output in the prefix.
func commitment(output []byte) []byte {
	publicValues := make([]byte, 256)
	copy(publicValues, output)
	return publicValues
}

func newServer(prover Prover, output io.Writer) *Server {
	return &Server{
		Prover:        prover,
		ClientVersion: "stateless-validator-fake-guest",
		Budget:        time.Minute,
		Out:           output,
		Exit:          func(int) { panic("unexpected exit") },
	}
}

func postReader(t *testing.T, server *Server, body io.Reader) map[string]any {
	t.Helper()
	recorder := httptest.NewRecorder()
	server.handler().ServeHTTP(recorder, httptest.NewRequest("POST", "/", body))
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

func proveRequestWith(fields map[string]string) string {
	encoded, _ := json.Marshal(fields)
	return `{"jsonrpc":"2.0","method":"engine_proveStatelessValidator","params":[` + string(encoded) + `],"id":7}`
}

func proveRequest(output []byte) string {
	return proveRequestWith(map[string]string{
		"blockHash":               "0xabc123",
		"blockNumber":             "0x1",
		"gasUsed":                 "0x3938700",
		"statelessInput":          "0x150102",
		"expectedStatelessOutput": "0x" + hex.EncodeToString(output),
	})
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

func TestWarmup(t *testing.T) {
	for _, tc := range []struct {
		prover *fakeProver
		want   string
	}{
		{&fakeProver{publicValues: commitment(warmupOutput)}, ""},
		// A guest built for another input format commits to an error at once and
		// warms no worker at all.
		{&fakeProver{publicValues: commitment([]byte{9})}, "does not compute it"},
		{&fakeProver{err: errors.New("down")}, "warming up the prover: down"},
	} {
		server := newServer(tc.prover, &bytes.Buffer{})
		server.Budget = 3 * time.Minute
		err := server.warmup(t.Context())
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("Warmup = %v, want %q", err, tc.want)
		}
		if !slices.Equal(tc.prover.budgets, []time.Duration{server.Budget}) {
			t.Errorf("budgets = %v, want the server budget", tc.prover.budgets)
		}
	}
}

// TestProve checks the full answer and the full output of each outcome of a
// proof. A failed proof warms the cluster again inside the call.
func TestProve(t *testing.T) {
	expected := []byte{1, 2, 3, 4}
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
		output   string
	}{
		{
			name:     "valid",
			prover:   &fakeProver{publicValues: commitment(expected), phases: []string{"queued", "prove", "prove", "recurse"}, pipeline: pipeline},
			request:  proveRequest(expected),
			proofs:   1,
			response: `{"jsonrpc":"2.0","id":7,"result":{"status":"VALID"}}`,
			output: `proving 0xabc123 (3 input bytes)
proving 0xabc123 phase queued
proving 0xabc123 phase prove
proving 0xabc123 phase recurse
proved 0xabc123 in 1.235s, ready wait 2ms, submit wait 1.5s
{"block":{"number":1,"hash":"0xabc123","gas_used":60000000},"timing":{"total_ms":1234},"throughput":{"mgas_per_sec":48.600000402894004},"statelessInputSize":3,"provingTimeMs":1234,"clusterReportedProvingTimeMs":4011,"proofSize":316119,"outputMatched":true,"pipeline":{"schemaVersion":1,"kinds":[{"name":"segment","label":"Segment","legend":"","row":"","phase":"base"}],"breakdown":["Trace Gen"],"workers":[{"name":"worker_0","node":"node1"}],"tasks":[[0,0,"24",1015,1100,[[0,40]]]]}}
`,
		},
		{
			name:     "mismatch",
			prover:   &fakeProver{publicValues: commitment([]byte{9, 9, 9})},
			request:  proveRequest([]byte{1, 2, 3}),
			proofs:   1,
			response: `{"jsonrpc":"2.0","id":7,"result":{"status":"INVALID","validationError":"stateless output mismatch","statelessOutput":"0x` + hex.EncodeToString(commitment([]byte{9, 9, 9})) + `"}}`,
			output: `proving 0xabc123 (3 input bytes)
proved 0xabc123 in 1.235s, ready wait 2ms, submit wait 1.5s
{"block":{"number":1,"hash":"0xabc123","gas_used":60000000},"timing":{"total_ms":1234},"throughput":{"mgas_per_sec":48.600000402894004},"statelessInputSize":3,"provingTimeMs":1234,"clusterReportedProvingTimeMs":4011,"proofSize":316119,"outputMatched":false}
`,
		},
		{
			name:     "nonzero tail",
			prover:   &fakeProver{publicValues: commitment([]byte{1, 2, 3})},
			request:  proveRequest([]byte{1, 2}),
			proofs:   1,
			response: `{"jsonrpc":"2.0","id":7,"result":{"status":"INVALID","validationError":"stateless output mismatch","statelessOutput":"0x` + hex.EncodeToString(commitment([]byte{1, 2, 3})) + `"}}`,
			output: `proving 0xabc123 (3 input bytes)
proved 0xabc123 in 1.235s, ready wait 2ms, submit wait 1.5s
{"block":{"number":1,"hash":"0xabc123","gas_used":60000000},"timing":{"total_ms":1234},"throughput":{"mgas_per_sec":48.600000402894004},"statelessInputSize":3,"provingTimeMs":1234,"clusterReportedProvingTimeMs":4011,"proofSize":316119,"outputMatched":false}
`,
		},
		{
			name:   "non-canonical quantities",
			prover: &fakeProver{publicValues: commitment(expected)},
			request: proveRequestWith(map[string]string{
				"blockHash": "0xabc123", "blockNumber": "0x00", "statelessInput": "0x150102", "expectedStatelessOutput": "0x01020304",
			}),
			proofs:   1,
			response: `{"jsonrpc":"2.0","id":7,"result":{"status":"VALID"}}`,
			output: `proving 0xabc123 (3 input bytes)
proved 0xabc123 in 1.235s, ready wait 2ms, submit wait 1.5s
{"block":{"number":0,"hash":"0xabc123","gas_used":0},"timing":{"total_ms":1234},"throughput":{"mgas_per_sec":0},"statelessInputSize":3,"provingTimeMs":1234,"clusterReportedProvingTimeMs":4011,"proofSize":316119,"outputMatched":true}
`,
		},
		{
			name:     "cluster error",
			prover:   &fakeProver{err: errors.New("cluster unavailable: down")},
			request:  proveRequest([]byte{1}),
			proofs:   2,
			response: `{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"cluster unavailable: down"}}`,
			output: `proving 0xabc123 (3 input bytes)
proving 0xabc123 failed: cluster unavailable: down
warming the cluster again after 0xabc123 failed: cluster unavailable: down
`,
		},
		{
			name:     "cluster error and a good warmup",
			prover:   &fakeProver{err: errors.New("connection dropped"), recovers: true},
			request:  proveRequest([]byte{1}),
			proofs:   2,
			response: `{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"connection dropped"}}`,
			output: `proving 0xabc123 (3 input bytes)
proving 0xabc123 failed: connection dropped
warmed the cluster again in 0s after the failure of 0xabc123
`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := &bytes.Buffer{}
			server := newServer(tc.prover, output)
			server.Budget = 3 * time.Minute
			recorder := httptest.NewRecorder()
			server.handler().ServeHTTP(recorder, httptest.NewRequest("POST", "/", strings.NewReader(tc.request)))
			if got := strings.TrimSpace(recorder.Body.String()); got != tc.response {
				t.Errorf("response = %s, want %s", got, tc.response)
			}
			if output.String() != tc.output {
				t.Errorf("output = %q, want %q", output.String(), tc.output)
			}
			inputs, _, _ := tc.prover.state()
			if len(inputs) != tc.proofs || len(inputs) == 2 && !bytes.Equal(inputs[1], warmupInput) {
				t.Errorf("proved %d inputs, want %d and the warmup block after a failure", len(inputs), tc.proofs)
			}
			if !slices.Equal(tc.prover.budgets, slices.Repeat([]time.Duration{server.Budget}, tc.proofs)) {
				t.Errorf("budgets = %v, want the server budget for each proof", tc.prover.budgets)
			}
		})
	}
}

func TestProveClusterErrorFailsRun(t *testing.T) {
	exited := 0
	prover := &fakeProver{err: errors.New("down")}
	server := newServer(prover, &bytes.Buffer{})
	server.FailRun = true
	server.Exit = func(code int) { exited = code; panic("exit") }

	defer func() {
		if recover() == nil || exited != 1 {
			t.Errorf("expected exit 1, got %d", exited)
		}
		if inputs, _, _ := prover.state(); len(inputs) != 1 {
			t.Errorf("proved %d inputs, want the exit before the warmup", len(inputs))
		}
		if !server.mu.TryLock() {
			t.Error("the exit left the proof mutex locked")
		}
	}()
	post(t, server, proveRequest([]byte{1}))
}

// A client that went away is never attributed to the cluster, whatever error
// the backend returns, and costs no warmup proof.
func TestProveClientDisconnectDoesNotFailRun(t *testing.T) {
	prover := &fakeProver{err: errors.New("prove job 7 timed out"), blocking: true}
	server := newServer(prover, &bytes.Buffer{})
	server.FailRun = true
	server.Exit = func(int) { t.Error("a disconnected client must not fail the run") }

	ctx, cancel := context.WithCancel(t.Context())
	request := httptest.NewRequest("POST", "/", strings.NewReader(proveRequest([]byte{1}))).WithContext(ctx)
	served := make(chan struct{})
	go func() { server.handler().ServeHTTP(httptest.NewRecorder(), request); close(served) }()
	waitFor(t, "the proof", func() bool { inputs, _, _ := prover.state(); return len(inputs) == 1 })
	cancel()
	<-served
	if inputs, _, _ := prover.state(); len(inputs) != 1 {
		t.Errorf("proved %d inputs, want no warmup for a client that went away", len(inputs))
	}
}

// TestRequestsDuringAProof sends each request that needs no proof while a proof
// holds the mutex, then a waiter whose context ends and a waiter that proves.
func TestRequestsDuringAProof(t *testing.T) {
	expected := []byte{1, 2, 3, 4}
	prover := &fakeProver{publicValues: commitment(expected), blocking: true, release: make(chan struct{})}
	output := &syncBuffer{}
	server := newServer(prover, output)
	answers := make(chan map[string]any, 2)
	go func() { answers <- post(t, server, proveRequest(expected)) }()
	waitFor(t, "the proof", func() bool { inputs, _, _ := prover.state(); return len(inputs) == 1 })

	oversized := io.MultiReader(
		strings.NewReader(`{"jsonrpc":"2.0","id":5,"method":"engine_proveStatelessValidator","params":[{"statelessInput":"0x`),
		io.LimitReader(zeros{}, 257<<20),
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
	dropped := httptest.NewRequest("POST", "/", strings.NewReader(proveRequestWith(map[string]string{
		"blockHash":               "0xdef456",
		"statelessInput":          "0x01",
		"expectedStatelessOutput": "0x01",
	}))).WithContext(ctx)
	recorder := httptest.NewRecorder()
	waited := make(chan struct{})
	go func() { server.handler().ServeHTTP(recorder, dropped); close(waited) }()
	waitFor(t, "the waiting line", func() bool { return strings.Contains(output.String(), "proving 0xdef456 waits") })
	cancel()
	go func() { answers <- post(t, server, proveRequest(expected)) }()
	waitFor(t, "the waiting line", func() bool {
		return strings.Contains(output.String(), "proving 0xabc123 waits for the proof in flight")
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
	if text := output.String(); strings.Count(text, "0xdef456") != 2 || !strings.Contains(text, "dropping 0xdef456 after context canceled\n") {
		t.Errorf("output %q, want the waiting line and the dropping line alone", text)
	}
}

type zeros struct{}

func (zeros) Read(buffer []byte) (int, error) {
	for i := range buffer {
		buffer[i] = '0'
	}
	return len(buffer), nil
}

// chunkedWriter writes in small pieces like a pipe that takes a large write in
// parts, so concurrent unguarded writes interleave.
type chunkedWriter struct{ buffer syncBuffer }

func (w *chunkedWriter) Write(data []byte) (int, error) {
	for chunk := range slices.Chunk(data, 512) {
		_, _ = w.buffer.Write(chunk)
		runtime.Gosched()
	}
	return len(data), nil
}

func TestLogLinesStayWhole(t *testing.T) {
	writer := &chunkedWriter{}
	server := newServer(&fakeProver{}, writer)
	long, short := strings.Repeat("x", 64<<10), "proving 0xabc123 waits for the proof in flight"
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			server.Logf("%s", []string{long, short}[i%2])
		}()
	}
	wg.Wait()
	lines := strings.Split(strings.TrimSuffix(writer.buffer.String(), "\n"), "\n")
	if len(lines) != 32 {
		t.Fatalf("output has %d lines, want 32", len(lines))
	}
	for _, line := range lines {
		if line != long && line != short {
			t.Fatalf("line of %d bytes is not a whole line", len(line))
		}
	}
}

// TestRun opens the port after the warmup and cancels the proof in flight at
// shutdown without a re-warm.
func TestRun(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	prover := &fakeProver{publicValues: commitment(warmupOutput), blocking: true, release: make(chan struct{})}
	output := &syncBuffer{}
	server := newServer(prover, output)
	server.FailRun = true
	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan error)
	go func() { ran <- server.Run(ctx, address) }()

	waitFor(t, "the warmup", func() bool { inputs, _, _ := prover.state(); return len(inputs) == 1 })
	if conn, err := net.Dial("tcp", address); err == nil {
		_ = conn.Close()
		t.Error("the port accepts a connection before the warmup returned")
	}
	prover.release <- struct{}{}
	waitFor(t, "the listener", func() bool { return strings.Contains(output.String(), "listening on") })
	if text := output.String(); text != "prover warmed in 0s\nlistening on "+address+"\n" {
		t.Errorf("output %q, want the warmup line before the listening line", text)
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
	waitFor(t, "the proof", func() bool { inputs, _, _ := prover.state(); return len(inputs) == 2 })

	started := time.Now()
	cancel()
	if err := <-ran; err != nil || time.Since(started) > time.Second {
		t.Errorf("Run = %v after %s, want nil inside 1s", err, time.Since(started))
	}
	inputs, contexts, returned := prover.state()
	if contexts[1].Err() == nil || returned != 2 || len(inputs) != 2 {
		t.Errorf("proof context error = %v, returned proofs %d, inputs %d, want a cancelled proof that returned and no re-warm", contexts[1].Err(), returned, len(inputs))
	}
	if resp := <-answered; rpcCode(resp) != float64(-32000) {
		t.Errorf("response = %v, want the cancelled proof answered", resp)
	}
}

package openvm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/han0110/provoor/internal/ereverifier"
	"github.com/han0110/provoor/internal/prove"
	"github.com/han0110/provoor/internal/prove/provetest"
)

var testELF = []byte("test")

// Each event stream subscription writes the next entry of streams.
type fakeManager struct {
	t             *testing.T
	script        provetest.Script
	streams       [][]string
	dropStarts    int
	refuseUploads int
	servedVK      []byte
	proof         []byte
	prover        *prove.Prover
	mu            sync.Mutex
	subscriptions int
	uploads       int
	readies       int
	unreadyStarts int
	started       []string
	cancelled     []string
	startBody     []byte
	uploaded      []byte
}

func startManager(t *testing.T, fake *fakeManager) *fakeManager {
	t.Helper()
	fake.t = t
	fake.proof = readFixture(t, "proof.bin")
	if fake.streams == nil {
		fake.streams = [][]string{{`"in_progress"`, `"completed"`}}
	}
	if fake.script.Hang {
		fake.streams = [][]string{{`"in_progress"`}}
	}
	if fake.servedVK == nil {
		fake.servedVK = readFixture(t, "baseline.bin")
	}
	server := httptest.NewServer(fake.handler())
	t.Cleanup(server.Close)
	prover, err := Dial(t.Context(), server.URL, testELF, readFixture(t, "baseline.bin"))
	if err != nil {
		t.Fatal(err)
	}
	prover.Logf = t.Logf
	t.Cleanup(func() { _ = prover.Close() })
	fake.prover = prover
	return fake
}

func (f *fakeManager) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /vk/{name}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("name") != programName(testELF) {
			http.Error(w, `{"error":"program is not in the loadout"}`, http.StatusNotFound)
			return
		}
		_, _ = w.Write(f.servedVK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		f.readies++
		f.mu.Unlock()
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("POST /upload_input/{id}", func(w http.ResponseWriter, r *http.Request) {
		file, header, err := r.FormFile("input")
		if err != nil || header.Filename != "input.bin" {
			f.t.Errorf("upload without the input.bin part: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		uploaded, _ := io.ReadAll(file)
		f.mu.Lock()
		f.uploaded = uploaded
		f.uploads++
		refuse := f.uploads <= f.refuseUploads
		f.mu.Unlock()
		if refuse {
			http.Error(w, "workers not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("Input staged"))
	})
	mux.HandleFunc("POST /start_proof", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var request struct {
			ProofUUID string `json:"proof_uuid"`
		}
		if err := json.Unmarshal(body, &request); err != nil {
			f.t.Errorf("start_proof body %s: %v", body, err)
		}
		f.mu.Lock()
		f.started = append(f.started, request.ProofUUID)
		f.startBody = body
		if f.readies == 0 {
			f.unreadyStarts++
		}
		refuse := len(f.started) <= f.script.Refusals
		drop := len(f.started) <= f.dropStarts
		f.mu.Unlock()
		switch {
		case drop:
			panic(http.ErrAbortHandler)
		case refuse:
			http.Error(w, `{"error":"Another proof is already running"}`, http.StatusConflict)
		default:
			_, _ = w.Write([]byte(`{"status":"started"}`))
		}
	})
	mux.HandleFunc("GET /proof_events/{id}", func(w http.ResponseWriter, r *http.Request) {
		if f.script.DropWait {
			http.Error(w, "Proof not found", http.StatusNotFound)
			return
		}
		f.mu.Lock()
		stream := f.streams[min(f.subscriptions, len(f.streams)-1)]
		f.subscriptions++
		f.mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		for _, data := range stream {
			fmt.Fprintf(w, "event: status\ndata: %s\n\n", data)
			w.(http.Flusher).Flush()
		}
		if f.script.Hang {
			<-r.Context().Done()
		}
	})
	mux.HandleFunc("GET /proof_state/{id}", func(w http.ResponseWriter, _ *http.Request) {
		if f.script.FailTelemetry {
			http.Error(w, "proof state unavailable", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"proof_uuid":"x","e2e_latency_ms":17805}`))
	})
	mux.HandleFunc("GET /proof_pipeline/{id}", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"proof_start_time":"2026-09-03T10:00:00.000Z",` +
			`"app_proofs":[{"worker_id":0,"dispatched_at_ms":1788429600010,"worker_start_ms":1788429600020,"worker_end_ms":1788429601690,"completed_at_ms":1788429601700,"segment_start":24,"segment_end":24,"queue_wait_ms":200,"metered_time_ms":300,"prove_time_ms":1140,"fastfwd_time_ms":40,"stark_prove_time_ms":1100,"compression_time_ms":0,"sub_metrics":{"trace_gen_time_ms":40}}],` +
			`"leaf_proofs":[],"internal_proofs":[]}`))
	})
	mux.HandleFunc("GET /workers", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"num_workers":1,"expected_num_workers":1,` +
			`"workers":[[0,{"worker_url":"http://10.0.0.1:8001","last_seen":"2026-09-03T10:00:00Z","worker_role":"full"}]]}`))
	})
	mux.HandleFunc("GET /proof/{id}", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(f.proof)
	})
	mux.HandleFunc("POST /cancel_proof", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ProofUUID string `json:"proof_uuid"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			f.t.Errorf("cancel_proof body: %v", err)
		}
		f.mu.Lock()
		f.cancelled = append(f.cancelled, request.ProofUUID)
		f.mu.Unlock()
		_, _ = w.Write([]byte(`{"status":"canceled"}`))
	})
	return mux
}

func (f *fakeManager) Prover() *prove.Prover { return f.prover }

func (f *fakeManager) Submitted() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.started)
}

// Cancelled leaves out the cancel of each refused proof, which only frees its staged input.
func (f *fakeManager) Cancelled() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.cancelled) - min(f.script.Refusals, len(f.started))
}

func (f *fakeManager) PublicValues() []byte { return readFixture(f.t, "public-values.bin") }

func (f *fakeManager) ProofBytes() int { return len(f.proof) }

// The fixtures are a real proof of the warmup block, produced by a cluster
// running the stateless-validator-reth-openvm-v2.1.0-preview guest of
// ere-guests v0.15.0. baseline.bin is the verification baseline the manager
// serves for it, and other-baseline.bin is the baseline of the ethrex guest of
// the same release, a program the proof does not attest to.
func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	contents, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return contents
}

func TestScenarios(t *testing.T) {
	provetest.Run(t, func(t *testing.T, script provetest.Script) provetest.Fake {
		fake := startManager(t, &fakeManager{script: script})
		// GET /readyz clears leftover work on the workers, so it comes before each proof.
		t.Cleanup(func() {
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.unreadyStarts != 0 {
				t.Errorf("start_proof came %d times before any GET /readyz", fake.unreadyStarts)
			}
		})
		return fake
	})
}

// A lost or refused answer to start_proof cancels that id and retries with a new
// one, a refused upload retries, and a refused stream fails at once.
func TestProveRecovers(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		fake                     *fakeManager
		wantErr                  string
		uploads, starts, cancels int
	}{
		{name: "lost admission", fake: &fakeManager{dropStarts: 1}, uploads: 2, starts: 2, cancels: 1},
		{name: "refused admission", fake: &fakeManager{script: provetest.Script{Refusals: 1}}, uploads: 2, starts: 2, cancels: 1},
		{name: "refused upload", fake: &fakeManager{refuseUploads: 1}, uploads: 2, starts: 1},
		{name: "refused stream", fake: &fakeManager{script: provetest.Script{DropWait: true}}, wantErr: "Proof not found", uploads: 1, starts: 1, cancels: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := startManager(t, tc.fake)
			started := time.Now()
			_, err := fake.prover.Prove(t.Context(), []byte("input"), time.Hour, func(string) {})
			if (err == nil) != (tc.wantErr == "") || err != nil && !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Prove = %v, want an error with %q", err, tc.wantErr)
			}
			if elapsed := time.Since(started); elapsed > time.Second {
				t.Errorf("Prove took %v, want under 1s", elapsed)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.uploads != tc.uploads || len(fake.started) != tc.starts || len(slices.Compact(slices.Sorted(slices.Values(fake.started)))) != tc.starts {
				t.Errorf("uploaded %d times and started %v, want %d uploads and %d different ids", fake.uploads, fake.started, tc.uploads, tc.starts)
			}
			if !slices.Equal(fake.cancelled, fake.started[:tc.cancels]) {
				t.Errorf("cancelled %v, want the first %d of %v", fake.cancelled, tc.cancels, fake.started)
			}
		})
	}
}

func TestStartBody(t *testing.T) {
	for _, tc := range []struct {
		budget      time.Duration
		timeoutSecs int64
	}{
		{budget: 300 * time.Millisecond, timeoutSecs: 1},
		{budget: 1500 * time.Millisecond, timeoutSecs: 2},
	} {
		t.Run(tc.budget.String(), func(t *testing.T) {
			fake := startManager(t, &fakeManager{})
			ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
			defer cancel()

			if _, err := fake.prover.Cluster.Submit(ctx, []byte("input")); err != nil {
				t.Fatalf("Submit: %v", err)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			var body struct {
				Program struct {
					Name    string `json:"name"`
					Version int    `json:"version"`
				} `json:"program"`
				InputAlreadyUploaded bool  `json:"input_already_uploaded"`
				TimeoutSecs          int64 `json:"timeout_secs"`
			}
			if err := json.Unmarshal(fake.startBody, &body); err != nil {
				t.Fatal(err)
			}
			if body.TimeoutSecs != tc.timeoutSecs {
				t.Errorf("timeout_secs %d, want %d", body.TimeoutSecs, tc.timeoutSecs)
			}
			if body.Program.Name != programName(testELF) || body.Program.Version != programVersion || body.InputAlreadyUploaded {
				t.Errorf("start_proof body %s, want program %s version %d and the input uploaded first", fake.startBody, programName(testELF), programVersion)
			}
			framed := append([]byte{1, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0}, "input\x00\x00\x00\x00\x00\x00\x00\x00"...)
			if !bytes.Equal(fake.uploaded, framed) {
				t.Errorf("uploaded %x, want the framed input", fake.uploaded)
			}
		})
	}
}

func TestDialRejectsOtherVerifyingKey(t *testing.T) {
	baseline, otherBaseline := readFixture(t, "baseline.bin"), readFixture(t, "other-baseline.bin")
	digest := func(key []byte) string {
		sum := sha256.Sum256(key)
		return hex.EncodeToString(sum[:])
	}
	for _, tc := range []struct {
		name     string
		elf      []byte
		vk       []byte
		wantText []string
		wantErr  error
	}{
		{name: "other key", elf: testELF, vk: otherBaseline, wantText: []string{digest(baseline), digest(otherBaseline)}},
		{name: "program not in the loadout", elf: []byte("other"), vk: baseline, wantText: []string{"loadout"}},
		{name: "malformed key", elf: testELF, vk: []byte("baseline"), wantErr: ereverifier.ErrDecodeProgramVK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer((&fakeManager{t: t, servedVK: baseline}).handler())
			defer server.Close()

			_, err := Dial(t.Context(), server.URL, tc.elf, tc.vk)
			if err == nil {
				t.Fatal("Dial succeeded, want an error")
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("Dial = %v, want %v", err, tc.wantErr)
			}
			for _, text := range tc.wantText {
				if !strings.Contains(err.Error(), text) {
					t.Errorf("Dial = %v, want it to hold %s", err, text)
				}
			}
		})
	}
}

func TestStreamReconnects(t *testing.T) {
	for _, tc := range []struct {
		name          string
		streams       [][]string
		wantText      string
		wantPhases    []string
		subscriptions int
	}{
		{
			// The first subscription ends without a settled status, and the
			// second one replays it and settles.
			name:          "reconnect then failed",
			streams:       [][]string{{`"in_progress"`}, {`{"failing":"worker died"}`, `{"failed":"worker died"}`}},
			wantText:      "worker died",
			wantPhases:    []string{"in_progress", "failing"},
			subscriptions: 2,
		},
		{
			// An event that does not parse ends the subscription.
			name:          "malformed then canceled",
			streams:       [][]string{{`"in_progress"`, `not json`}, {`"canceled"`}},
			wantText:      "cancelled",
			wantPhases:    []string{"in_progress"},
			subscriptions: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := startManager(t, &fakeManager{streams: tc.streams})

			var phases []string
			_, err := fake.prover.Cluster.Wait(t.Context(), "proof", func(phase string) { phases = append(phases, phase) })
			if err == nil || !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("Wait = %v, want an error with %q", err, tc.wantText)
			}
			if !slices.Equal(phases, tc.wantPhases) {
				t.Errorf("phases %v, want %v", phases, tc.wantPhases)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.subscriptions != tc.subscriptions {
				t.Errorf("subscribed %d times, want %d", fake.subscriptions, tc.subscriptions)
			}
		})
	}
}

// A forwarder must never accept a proof for another program.
func TestVerifyRejects(t *testing.T) {
	tampered := readFixture(t, "proof.bin")
	tampered[len(tampered)/2] ^= 1
	for _, tc := range []struct {
		name      string
		baseline  string
		proof     []byte
		closed    bool
		wantTexts []string // one of them
	}{
		{name: "another program", baseline: "other-baseline.bin", proof: readFixture(t, "proof.bin"), wantTexts: []string{"verifying the proof"}},
		{name: "changed byte", baseline: "baseline.bin", proof: tampered, wantTexts: []string{"verifying the proof", "decoding the proof envelope"}},
		{name: "undecodable bytes", baseline: "baseline.bin", proof: []byte("not-an-encoded-proof"), wantTexts: []string{"decoding the proof envelope"}},
		{name: "closed verifier", baseline: "baseline.bin", proof: readFixture(t, "proof.bin"), closed: true, wantTexts: []string{"running the verifier"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verifier, err := ereverifier.New(ereverifier.OpenVM, readFixture(t, tc.baseline))
			if err != nil {
				t.Fatal(err)
			}
			if tc.closed {
				verifier.Close()
			} else {
				t.Cleanup(verifier.Close)
			}
			_, err = (&client{verifier: verifier}).verify(tc.proof)
			if err == nil || !slices.ContainsFunc(tc.wantTexts, func(text string) bool { return strings.Contains(err.Error(), text) }) {
				t.Errorf("verify = %v, want an error with one of %q", err, tc.wantTexts)
			}
		})
	}
}

func TestClassifyStartError(t *testing.T) {
	for _, tc := range []struct {
		err     error
		refused bool
	}{
		{&statusError{http.StatusConflict, `{"error":"program_not_in_loadout","message":"..."}`}, false},
		{&statusError{http.StatusConflict, `{"error":"Another proof is already running"}`}, true},
		{&statusError{http.StatusServiceUnavailable, `{"error":"workers not ready"}`}, true},
		{&statusError{http.StatusInternalServerError, `1 of 2 workers failed to accept work: x`}, true},
		{&statusError{http.StatusInternalServerError, `Failed to upload input to workers: x`}, true},
		{&statusError{http.StatusInternalServerError, `no input staged for proof`}, false},
		{errors.New("connection reset by peer"), true},
	} {
		if err := classifyStartError(tc.err); errors.Is(err, prove.ErrRefused) != tc.refused {
			t.Errorf("classifyStartError(%v) = %v, want refused %t", tc.err, err, tc.refused)
		}
	}
}

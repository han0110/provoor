package zisk

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/han0110/provoor/internal/deploy"
)

// The service golden shows the defaults, so each case sets a knob.
func TestWorkerArgs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*Config)
		numaNodes int
		pairs     [][2]string
	}{
		{
			name: "set knobs reach the worker",
			configure: func(cfg *Config) {
				cfg.Verbose = 1
				cfg.Prover.CPUMops = true
				cfg.Prover.MaxStreams = 4
				cfg.Prover.NumberThreadsWitness = 8
				cfg.Prover.MaxWitnessStored = 4
				cfg.Prover.MinimalMemory = true
			},
			numaNodes: 1,
			pairs: [][2]string{
				{"--worker-id", "worker_1-gpu_0_1"}, {"--compute-capacity", "20"}, {"--gpu", "--cpu-mops"},
				{"--max-streams", "4"}, {"--number-threads-witness", "8"}, {"--max-witness-stored", "4"}, {"--minimal-memory", "-v"},
			},
		},
		{
			name:      "ranks per numa node derive from the facts",
			configure: func(cfg *Config) { cfg.Prover.MPINp = 4 },
			numaNodes: 2,
			pairs:     [][2]string{{"-np", "4"}, {"-map-by", "ppr:2:numa"}},
		},
		{
			name:      "explicit config skips derivation",
			configure: func(cfg *Config) { cfg.Prover.MPINp, cfg.Prover.MPINumaPpr, cfg.Prover.MPIThreads = 4, 2, 16 },
			pairs:     [][2]string{{"-map-by", "ppr:2:numa"}, {"-x", "RAYON_NUM_THREADS=16"}},
		},
		{name: "derivation floors at one", configure: func(*Config) {}, numaNodes: 4, pairs: [][2]string{{"-map-by", "ppr:1:numa"}}},
	} {
		cfg := minimal(t)
		tc.configure(cfg)
		args := workerArgs(cfg, cfg.Workers[1], deploy.WorkerName(1, cfg.Workers[1].GPU), tc.numaNodes)
		joined := " " + strings.Join(args, " ") + " "
		for _, pair := range tc.pairs {
			if !strings.Contains(joined, " "+pair[0]+" "+pair[1]+" ") {
				t.Errorf("%s: args = %v, want %v %v", tc.name, args, pair[0], pair[1])
			}
		}
	}
}

// TestWorkerHealthProbe drives the real probe against a stub endpoint with a
// recording pkill on PATH, so only the worker's own unhealthy verdict or a
// run of failures after it answered kills the ranks.
func TestWorkerHealthProbe(t *testing.T) {
	stat, err := os.ReadFile("/proc/1/stat")
	if err != nil {
		t.Fatal(err)
	}
	state := "/tmp/zisk-health-" + strings.Fields(string(stat))[21]
	os.Remove(state)
	t.Cleanup(func() { os.Remove(state) })

	var status atomic.Int32
	var body atomic.Value
	status.Store(http.StatusOK)
	body.Store("zisk-worker ok, event loop idle 0s\n")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte(body.Load().(string)))
	}))
	defer server.Close()

	port, err := strconv.Atoi(server.URL[strings.LastIndex(server.URL, ":")+1:])
	if err != nil {
		t.Fatalf("port from %s: %v", server.URL, err)
	}

	marker := filepath.Join(t.TempDir(), "killed")
	path := stubs(t, map[string]string{"pkill": "touch " + marker + "\n"})
	run := func() (healthy, killed bool) {
		os.Remove(marker)
		cmd := exec.Command("sh", "-c", workerHealthProbe(port))
		cmd.Env = append(os.Environ(), path)
		runErr := cmd.Run()
		_, statErr := os.Stat(marker)
		return runErr == nil, statErr == nil
	}

	if healthy, killed := run(); !healthy || killed {
		t.Errorf("serving 200: healthy = %v, killed = %v, want true and false", healthy, killed)
	}

	status.Store(http.StatusServiceUnavailable)
	if healthy, killed := run(); healthy || !killed {
		t.Errorf("serving 503: healthy = %v, killed = %v, want false and true", healthy, killed)
	}

	status.Store(http.StatusOK)
	body.Store("# HELP python_gc_objects_collected_total\n")
	if healthy, killed := run(); healthy || killed {
		t.Errorf("another service on the port: healthy = %v, killed = %v, want false and false", healthy, killed)
	}

	body.Store("zisk-worker ok, event loop idle 0s\n")
	run()
	server.Close()
	for range workerHealthMaxMisses - 1 {
		if healthy, killed := run(); healthy || killed {
			t.Fatalf("seen, not listening: healthy = %v, killed = %v, want false and false", healthy, killed)
		}
	}
	if healthy, killed := run(); healthy || !killed {
		t.Errorf("seen, not listening %d times: healthy = %v, killed = %v, want false and true",
			workerHealthMaxMisses, healthy, killed)
	}

	os.Remove(state)
	if healthy, killed := run(); healthy || killed {
		t.Errorf("never seen, not listening: healthy = %v, killed = %v, want false and false", healthy, killed)
	}
}

func TestProvingKeyArchive(t *testing.T) {
	cases := map[string]string{
		"1.2.0-alpha": "zisk-provingkey-1.2.0-alpha.tar.gz",
		"1.3.2-alpha": "zisk-provingkey-1.3.2-alpha-blake3.tar.gz",
		"1.4.0-alpha": "zisk-provingkey-1.4.0-alpha.tar.gz",
	}
	for version, want := range cases {
		if got := provingKeyArchive(version); got != want {
			t.Errorf("provingKeyArchive(%q) = %q, want %q", version, got, want)
		}
	}
}

// stubs writes each script to a directory that the returned PATH puts first.
func stubs(t *testing.T, scripts map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, script := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return "PATH=" + dir + ":" + os.Getenv("PATH")
}

func TestProgramSetupScript(t *testing.T) {
	for _, tc := range []struct {
		name, derived string
		wantErr       bool
	}{
		{name: "equal key", derived: "vk"},
		{name: "other key", derived: "other", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cache := filepath.Join(dir, "cache")
			if err := os.Mkdir(cache, 0o755); err != nil {
				t.Fatal(err)
			}
			vk := filepath.Join(dir, "guest.vk")
			if err := os.WriteFile(vk, []byte("vk"), 0o644); err != nil {
				t.Fatal(err)
			}
			// The sleep moves the key past the mtime tick of the script marker.
			path := stubs(t, map[string]string{"cargo-zisk-dev-gpu": "sleep 0.05; printf %s \"$DERIVED\" > \"$CACHE_DIR/guest.verkey.bin\"\n"})
			cmd := exec.Command("bash", "-c", programSetupScript)
			cmd.Env = append(os.Environ(), path, "TMPDIR="+dir, "ELF_PATH=/guest.elf", "VK_PATH="+vk,
				"PROVING_KEY_DIR="+dir, "CACHE_DIR="+cache, "DERIVED="+tc.derived)
			output, err := cmd.CombinedOutput()
			if (err != nil) != tc.wantErr {
				t.Errorf("program-setup.sh = %v, want an error %v\n%s", err, tc.wantErr, output)
			}
		})
	}
}

func TestSetupScriptWritesMarkerLast(t *testing.T) {
	for _, tc := range []struct {
		name       string
		check      string
		wantMarker bool
	}{
		{name: "check passes", check: "exit 0", wantMarker: true},
		{name: "check fails", check: "exit 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			provingKey := filepath.Join(dir, "provingKey")
			if err := os.Mkdir(provingKey, 0o755); err != nil {
				t.Fatal(err)
			}
			leftover := filepath.Join(provingKey, "truncated.bin")
			if err := os.WriteFile(leftover, []byte("partial"), 0o644); err != nil {
				t.Fatal(err)
			}
			marker := filepath.Join(provingKey, ".provoor-complete")
			path := stubs(t, map[string]string{
				"curl": "exit 0\n",
				// The stub extracts one key file when -C names the parent of the volume.
				"tar": fmt.Sprintf("while [ $# -gt 0 ]; do [ \"$1\" = -C ] && [ \"$2\" = %q ] && touch %q && exit 0; shift; done; exit 4\n",
					dir, filepath.Join(provingKey, "key.bin")),
				"cargo-zisk-dev-gpu": "[ ! -e \"$SETUP_MARKER\" ] || exit 3\n" + tc.check + "\n",
			})
			cmd := exec.Command("bash", "-c", setupScript)
			cmd.Env = append(os.Environ(), path, "TMPDIR="+dir, "KEY_URL=https://example.com/pk.tar.gz",
				"PROVING_KEY_DIR="+provingKey, "SETUP_MARKER="+marker)
			output, err := cmd.CombinedOutput()
			if (err == nil) != tc.wantMarker {
				t.Errorf("setup.sh = %v\n%s", err, output)
			}
			if _, err := os.Stat(marker); (err == nil) != tc.wantMarker {
				t.Errorf("marker exists = %v, want %v", err == nil, tc.wantMarker)
			}
			if _, err := os.Stat(leftover); err == nil {
				t.Errorf("setup.sh kept %s of an earlier run", leftover)
			}
			if _, err := os.Stat(filepath.Join(provingKey, "key.bin")); err != nil {
				t.Errorf("setup.sh did not extract into the parent of the proving key: %v\n%s", err, output)
			}
		})
	}
}

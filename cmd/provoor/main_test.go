package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/docker/dockertest"
)

var update = flag.Bool("update", false, "rewrite the help goldens")

func TestHelpGolden(t *testing.T) {
	paths, err := filepath.Glob("testdata/help/*.txt")
	if err != nil || len(paths) == 0 {
		t.Fatalf("help goldens = %v, %v", paths, err)
	}

	// The concurrency default follows the CPU count of the host.
	hostDefault := fmt.Sprintf("(default %d)", min(16, runtime.NumCPU()))

	for _, path := range paths {
		name := strings.TrimSuffix(filepath.Base(path), ".txt")
		t.Run(name, func(t *testing.T) {
			var got bytes.Buffer

			root := newRoot(slog.New(slog.DiscardHandler))
			root.SetOut(&got)
			root.SetArgs(append(strings.Split(name, "_")[1:], "--help"))

			if err := root.Execute(); err != nil {
				t.Fatal(err)
			}

			if *update {
				if err := os.WriteFile(path, []byte(strings.ReplaceAll(got.String(), hostDefault, "(default 16)")), 0o644); err != nil {
					t.Fatal(err)
				}
			}

			golden, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}

			if want := strings.ReplaceAll(string(golden), "(default 16)", hostDefault); got.String() != want {
				t.Errorf("help =\n%s\nwant\n%s", got.String(), want)
			}
		})
	}
}

// down --volumes removes the containers and the volumes only after a yes.
func TestDownVolumesConfirm(t *testing.T) {
	config := filepath.Join(t.TempDir(), "zisk.yaml")
	if err := os.WriteFile(config, []byte("zkvm: zisk\nzkvm_version: 1.4.0-alpha\nguests:\n  - { elf: /guests/a.elf, vk: /guests/a.vk }\nworkers:\n  - { gpu: { device_ids: [0] } }\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	listing := "Volumes to remove (2):\n  - provoor-zisk-cache-1.4.0-alpha on local\n  - provoor-zisk-proving-key-1.4.0-alpha on local\n" +
		"Remove the containers and these volumes? [y/N] "
	zisk := map[string]string{docker.Label: "zisk"}
	foreign := map[string]map[string]string{"container/postgres": nil, "volume/data": nil}

	for _, tc := range []struct {
		name     string
		force    bool
		input    string
		terminal bool
		wantErr  string
	}{
		{name: "yes", input: "Y\n", terminal: true},
		{name: "no", input: "n\n", terminal: true, wantErr: "down cancelled, nothing was removed"},
		{name: "end of input", terminal: true, wantErr: "down cancelled, nothing was removed"},
		{name: "force", force: true},
		{name: "no terminal", input: "y\n", wantErr: "pass --force"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			daemon := dockertest.New()
			daemon.AddContainer("postgres", nil, true)
			daemon.AddVolume("data", nil)

			for _, name := range []string{"zisk-coordinator", "zisk-worker"} {
				daemon.AddContainer(name, zisk, true)
			}

			for _, name := range []string{"provoor-zisk-cache-1.4.0-alpha", "provoor-zisk-proving-key-1.4.0-alpha"} {
				daemon.AddVolume(name, zisk)
			}

			before := daemon.Snapshot()
			engine := deploy.NewEngine(slog.New(slog.DiscardHandler), func(context.Context, string) (*docker.Host, error) {
				return docker.New("", daemon), nil
			})

			var stderr bytes.Buffer

			cmd := newDownCmd(engine, func(io.Reader) bool { return tc.terminal })
			cmd.SilenceUsage = true // as under the root command
			cmd.SetIn(strings.NewReader(tc.input))
			cmd.SetErr(&stderr)
			cmd.SetArgs([]string{"--config", config, "--volumes", fmt.Sprintf("--force=%t", tc.force)})

			err := cmd.Execute()
			if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("down = %v, want %q", err, tc.wantErr)
			}

			want := foreign
			if tc.wantErr != "" {
				want = before
			}

			if got := daemon.Snapshot(); !reflect.DeepEqual(got, want) {
				t.Errorf("snapshot after down = %v, want %v", got, want)
			}

			if asked := strings.HasPrefix(stderr.String(), listing); asked != tc.terminal {
				t.Errorf("down asked %t, want %t, stderr\n%s", asked, tc.terminal, stderr.String())
			}
		})
	}
}

// Each example must pass through scripts/provoor.sh with the names of .env.example and then load.
func TestExamplesLoad(t *testing.T) {
	paths, err := filepath.Glob("../../examples/*.example.yaml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("examples = %v, %v", paths, err)
	}

	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			materialized := materialize(t, path)
			if _, err := loadBackend(materialized); err != nil {
				t.Fatalf("loadBackend = %v", err)
			}

			config, err := os.ReadFile(materialized)
			if err != nil {
				t.Fatal(err)
			}

			unknownKeyPath := filepath.Join(t.TempDir(), filepath.Base(path))
			if err := os.WriteFile(unknownKeyPath, append(config, "\nunknown: 1\n"...), 0o600); err != nil {
				t.Fatal(err)
			}

			if _, err := loadBackend(unknownKeyPath); err == nil || !strings.Contains(err.Error(), "unknown") {
				t.Errorf("loadBackend = %v, want the unknown key rejected", err)
			}
		})
	}
}

// materialize runs resolve_config of scripts/config.sh on a copy of the example, with .env.example as .env.
func materialize(t *testing.T, example string) string {
	t.Helper()

	root := t.TempDir()

	for source, target := range map[string]string{
		"../../scripts/config.sh": "scripts/config.sh",
		"../../.env.example":      ".env",
		example:                   "examples/" + filepath.Base(example),
	} {
		data, err := os.ReadFile(source)
		if err != nil {
			t.Fatal(err)
		}

		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, target)), 0o755); err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(filepath.Join(root, target), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	script := `. scripts/config.sh && resolve_config "examples/$1" && printf %s "$resolved"`
	command := exec.CommandContext(t.Context(), "bash", "-c", script, "bash", filepath.Base(example))
	command.Dir = root

	resolved, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("scripts/config.sh on %s = %v\n%s", filepath.Base(example), err, resolved)
	}

	return string(resolved)
}

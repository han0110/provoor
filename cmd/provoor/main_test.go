package main

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestHelpGolden(t *testing.T) {
	paths, err := filepath.Glob("testdata/help/*.txt")
	if err != nil || len(paths) == 0 {
		t.Fatalf("help goldens = %v, %v", paths, err)
	}

	for _, path := range paths {
		name := strings.TrimSuffix(filepath.Base(path), ".txt")
		t.Run(name, func(t *testing.T) {
			golden, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			// The concurrency default follows the CPU count of the host.
			want := strings.ReplaceAll(string(golden), "(default 16)", fmt.Sprintf("(default %d)", min(16, runtime.NumCPU())))

			var got bytes.Buffer

			root := newRoot(slog.New(slog.DiscardHandler))
			root.SetOut(&got)
			root.SetArgs(append(strings.Split(name, "_")[1:], "--help"))

			if err := root.Execute(); err != nil {
				t.Fatal(err)
			}

			if got.String() != want {
				t.Errorf("help =\n%s\nwant\n%s", got.String(), want)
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

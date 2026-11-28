package main

import (
	"bytes"
	"fmt"
	"os"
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
			root := newRoot()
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

func TestExamplesLoad(t *testing.T) {
	paths, err := filepath.Glob("../../examples/*.example.yaml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("examples = %v, %v", paths, err)
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			if _, err := loadBackend(path); err != nil {
				t.Fatalf("loadBackend = %v", err)
			}
			config, err := os.ReadFile(path)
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

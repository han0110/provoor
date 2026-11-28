package deploy

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestDCGMEngine covers the two engines. An embedded engine needs each GPU,
// SYS_ADMIN for the profiling fields, and root. A host engine needs none of
// them.
func TestDCGMEngine(t *testing.T) {
	for _, tc := range []struct {
		engine string
		gpus   int
		capAdd []string
		user   string
	}{
		{engine: "", gpus: 1, capAdd: []string{"SYS_ADMIN"}},
		{engine: "127.0.0.1:5555", user: "65534:65534"},
	} {
		c := sidecarService(Sidecar{Kind: sidecarDCGM, NVHostEngine: tc.engine}, 250*time.Millisecond).Container
		remote := slices.Contains(c.Config.Cmd, "-r") && slices.Contains(c.Config.Cmd, tc.engine)
		if len(c.HostConfig.DeviceRequests) != tc.gpus || !slices.Equal(c.HostConfig.CapAdd, tc.capAdd) || c.Config.User != tc.user || remote != (tc.engine != "") {
			t.Errorf("engine %q gives devices %v, capabilities %v, user %q, command %v", tc.engine, c.HostConfig.DeviceRequests, c.HostConfig.CapAdd, c.Config.User, c.Config.Cmd)
		}
	}
}

// TestDCGMFieldsMatchTheCollector keeps the sidecar and the benchmarkoor
// collector in step, and guards the file the exporter reads, which rejects a
// malformed line at startup.
func TestDCGMFieldsMatchTheCollector(t *testing.T) {
	source, err := os.ReadFile(filepath.Join("..", "..", "benchmarkoor", "pkg", "remotemetrics", "exporter.go"))
	if err != nil {
		t.Fatal(err)
	}
	recorded := map[string]bool{}
	for _, match := range regexp.MustCompile(`"(DCGM_FI_[A-Z0-9_]+)":\s*\{`).FindAllStringSubmatch(string(source), -1) {
		recorded[match[1]] = true
	}
	served := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(dcgmFields)), "\n") {
		columns := strings.Split(line, ",")
		if len(columns) != 3 {
			t.Errorf("line %q has %d columns, want a name, a type, and help text", line, len(columns))
			continue
		}
		name, kind := strings.TrimSpace(columns[0]), strings.TrimSpace(columns[1])
		if served[name] || kind != "counter" && kind != "gauge" || strings.TrimSpace(columns[2]) == "" {
			t.Errorf("line %q repeats a field, has no counter or gauge type, or has no help text", line)
		}
		if !recorded[name] {
			t.Errorf("field %s is served but never recorded", name)
		}
		served[name] = true
	}
	for name := range recorded {
		if !served[name] {
			t.Errorf("field %s is recorded but never served", name)
		}
	}
}

// TestSidecarName guards the one container name derived from a node, since
// Docker accepts only [a-zA-Z0-9][a-zA-Z0-9_.-]*.
func TestSidecarName(t *testing.T) {
	valid := regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
	for _, node := range []string{"local", "rig-01", "10.0.0.1", "node_1", "RIG.example.com", "fe80::1", "host with space", "a/b", ""} {
		for kind := range sidecarPrefix {
			if got := sidecarName(kind, node); !valid.MatchString(got) {
				t.Errorf("node %q yields %q, which docker rejects", node, got)
			}
		}
	}
}

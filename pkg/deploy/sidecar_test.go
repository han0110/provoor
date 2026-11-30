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

const hostEngine = "127.0.0.1:5555"

// An embedded engine needs each GPU, SYS_ADMIN for the profiling fields, and root. A host engine needs none.
func TestDCGMEngine(t *testing.T) {
	for _, tc := range []struct {
		engine string
		gpus   int
		capAdd []string
		user   string
	}{
		{engine: "", gpus: 1, capAdd: []string{"SYS_ADMIN"}},
		{engine: hostEngine, user: "65534:65534"},
	} {
		c := sidecarService(Sidecar{Kind: sidecarDCGM, NVHostEngine: tc.engine}, 250*time.Millisecond, sidecarStable).Container

		remote := slices.Contains(c.Config.Cmd, "-r") && slices.Contains(c.Config.Cmd, tc.engine)
		if len(c.HostConfig.DeviceRequests) != tc.gpus || !slices.Equal(c.HostConfig.CapAdd, tc.capAdd) || c.Config.User != tc.user || remote != (tc.engine != "") {
			t.Errorf("engine %q gives devices %v, capabilities %v, user %q, command %v", tc.engine, c.HostConfig.DeviceRequests, c.HostConfig.CapAdd, c.Config.User, c.Config.Cmd)
		}
	}
}

// The sidecar and the benchmarkoor collector share the field list, and the exporter rejects a malformed
// line at startup.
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

// Docker accepts only [a-zA-Z0-9][a-zA-Z0-9_.-]* as a container name.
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

// Package deploytest holds the host facts, the configuration file, and the golden checks of the backend tests.
package deploytest

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/docker/docker/api/types/mount"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
)

var update = flag.Bool("update", false, "rewrite the golden files")

// Facts returns the facts of hosts with 32 CPUs, one NUMA node, and the GPUs 0 to 3 each.
func Facts(hosts []string) map[string]docker.Facts {
	facts := map[string]docker.Facts{}
	for _, ssh := range hosts {
		facts[ssh] = docker.Facts{CPUs: 32, NUMANodes: 1, GPUs: []int{0, 1, 2, 3}, Listening: map[int]bool{}}
	}

	return facts
}

// WriteConfig writes content to a configuration file in a temporary directory and returns its path.
func WriteConfig(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "cluster.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	return path
}

// Golden compares the indented JSON of value with the golden file at path. The -update flag rewrites the file.
func Golden(t *testing.T, path string, value any) {
	t.Helper()

	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}

	var decoded any
	if err = json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}

	got, err := json.MarshalIndent(compact(decoded), "", "  ")
	if err != nil {
		t.Fatal(err)
	}

	got = append(got, '\n')
	if *update {
		if writeErr := os.WriteFile(path, got, 0o644); writeErr != nil { //nolint:gosec // a golden file of the repository is readable by each user
			t.Fatal(writeErr)
		}
	}

	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(want, got) {
		t.Errorf("value differs from %s, run go test -update to see the diff", path)
	}
}

// ServicesGolden checks the services of each example of zkvm against its golden file
// and the containers of the configuration with their named volumes against the services.
func ServicesGolden[B deploy.Backend](t *testing.T, zkvm string, load func(string) (B, error), resolve func(B) B) {
	t.Helper()

	paths, err := filepath.Glob("../../examples/" + zkvm + "-*.example.yaml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("examples = %v, %v", paths, err)
	}

	for _, path := range paths {
		name := strings.TrimSuffix(filepath.Base(path), ".example.yaml")
		t.Run(name, func(t *testing.T) {
			cfg, err := load(path)
			if err != nil {
				t.Fatal(err)
			}

			services, err := resolve(cfg).Services(Facts(cfg.Base().Hosts()))
			if err != nil {
				t.Fatal(err)
			}

			Golden(t, filepath.Join("testdata", "services-"+name+".golden.json"), Services(services))

			deployed := make([]deploy.Deployed, len(services))
			for i := range services {
				deployed[i] = deploy.Deployed{Host: services[i].Host, Name: services[i].Container.Name, Label: services[i].Label}
				for _, m := range services[i].Container.HostConfig.Mounts {
					if m.Type == mount.TypeVolume && m.Source != "" {
						deployed[i].Volumes = append(deployed[i].Volumes, m.Source)
					}
				}
			}

			if got := cfg.Containers(); !reflect.DeepEqual(got, deployed) {
				t.Errorf("Containers = %+v, want the services %+v", got, deployed)
			}
		})
	}
}

// Services returns the services in a form whose JSON shows each file as its lines.
func Services(services []deploy.Service) []any {
	readable := make([]any, len(services))
	for i := range services {
		readable[i] = readableService(services[i])
	}

	return readable
}

func readableService(service deploy.Service) any { //nolint:gocritic // the copy clears Files without a change to the caller
	files := map[string][]string{}
	for path, data := range service.Container.Files {
		files[path] = strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	}

	service.Container.Files = nil

	return struct {
		deploy.Service
		Files map[string][]string `json:",omitempty"` //nolint:tagliatelle // the key of the golden files
	}{service, files}
}

// An object empty from the start stays as a member of a set such as Config.Volumes.
// An array keeps its zero items unless each one is zero, so a blank line of a file stays.
func compact(value any) any {
	switch v := value.(type) {
	case map[string]any:
		if len(v) == 0 {
			return v
		}

		kept := map[string]any{}

		for key, field := range v {
			if field = compact(field); field != nil {
				kept[key] = field
			}
		}

		if len(kept) == 0 {
			return nil
		}

		return kept
	case []any:
		if !slices.ContainsFunc(v, func(item any) bool { return compact(item) != nil }) {
			return nil
		}

		kept := make([]any, len(v))
		for i, item := range v {
			if kept[i] = compact(item); kept[i] == nil {
				kept[i] = item
			}
		}

		return kept
	case bool:
		if !v {
			return nil
		}
	case float64:
		if v == 0 {
			return nil
		}
	case string:
		if v == "" {
			return nil
		}
	case nil:
		return nil
	}

	return value
}

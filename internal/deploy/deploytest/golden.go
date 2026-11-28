// Package deploytest holds the host facts, the configuration file, and the golden checks of the backend tests.
package deploytest

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/han0110/provoor/internal/deploy"
	"github.com/han0110/provoor/internal/docker"
)

var update = flag.Bool("update", false, "rewrite the golden files")

func Facts(hosts []string) map[string]docker.Facts {
	facts := map[string]docker.Facts{}
	for _, ssh := range hosts {
		facts[ssh] = docker.Facts{CPUs: 32, NUMANodes: 1, GPUs: []int{0, 1, 2, 3}, Listening: map[int]bool{}}
	}
	return facts
}

func WriteConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cluster.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func Golden(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	got, err := json.MarshalIndent(compact(decoded), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	if *update {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(got) {
		t.Errorf("value differs from %s, run go test -update to see the diff", path)
	}
}

// ServicesGolden checks the services of each example of zkvm against its golden file
// and the containers of the configuration against the services.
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
			coordinator, workers, err := resolve(cfg).Services(Facts(cfg.Base().Hosts()))
			if err != nil {
				t.Fatal(err)
			}
			Golden(t, filepath.Join("testdata", "services-"+name+".golden.json"), Services(coordinator, workers))
			var deployed []deploy.Deployed
			for _, service := range append([]deploy.Service{coordinator}, workers...) {
				deployed = append(deployed, deploy.Deployed{Host: service.Host, Name: service.Container.Name, Label: service.Label})
			}
			if got := cfg.Containers(); !slices.Equal(got, deployed) {
				t.Errorf("Containers = %+v, want the services %+v", got, deployed)
			}
		})
	}
}

func Services(coordinator deploy.Service, workers []deploy.Service) []any {
	services := []any{readable(coordinator)}
	for _, worker := range workers {
		services = append(services, readable(worker))
	}
	return services
}

func readable(service deploy.Service) any {
	files := map[string][]string{}
	for path, data := range service.Container.Files {
		files[path] = strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	}
	service.Container.Files = nil
	return struct {
		deploy.Service
		Files map[string][]string `json:",omitempty"`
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

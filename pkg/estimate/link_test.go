package estimate

import (
	"cmp"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ethpandaops/benchmarkoor/pkg/executor"
	"github.com/han0110/provoor/pkg/ereserver"
)

func TestLink(t *testing.T) {
	const id = "1790500000_aaaaaaaa_reth-zisk"

	for _, tc := range []struct {
		name        string
		kind        Kind
		suiteHash   string
		elfSHA256   string
		runEstimate bool
		taken       bool
		outside     bool
		wantIndexed bool
		wantErr     string
	}{
		{name: Estimate.Name, wantIndexed: true},
		{name: "profile renames its estimate", kind: Profile, wantIndexed: true},
		{name: "profile keeps the estimate of the run", kind: Profile, runEstimate: true},
		{name: "other suite", suiteHash: "0c1d2e3f4a5b6c7d", wantErr: "suite 0c1d2e3f4a5b6c7d, not of suite " + suiteHash},
		{name: "other elf", elfSHA256: "1b0d", wantErr: "elf 1b0d, not of elf " + elfSHA256},
		{name: "existing destination", taken: true, wantErr: "exists already"},
		{name: "outside the results directory of the run", outside: true, wantErr: "is not in"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := cmp.Or(tc.kind, Estimate)
			results, runDir := writeRun(t, "v1.3.1-alpha", okTest)
			linked := &artifact{
				SuiteHash: cmp.Or(tc.suiteHash, suiteHash), ELFSHA256: cmp.Or(tc.elfSHA256, elfSHA256),
				Tests:    map[string]*ereserver.CostEstimation{okTest: {Cost: map[string]uint64{costMain: 1}}},
				Failures: map[string]string{},
			}

			parent := results
			if tc.outside {
				parent = t.TempDir()
			}
			// A profile wrote its estimate at its id.
			for _, path := range []string{k.artifactPath(parent, id), Estimate.artifactPath(results, id)} {
				writeTestArtifact(t, path, linked)
			}

			if tc.runEstimate {
				writeTestArtifact(t, Estimate.artifactPath(results, "run"), linked)
			}

			if tc.taken {
				writeTestArtifact(t, k.artifactPath(results, "run"), linked)
			}

			index := filepath.Join(results, "estimates", "index.json")
			writeFiles(t, map[string]string{index: "{}"})

			err := newTestRunner(k, noDocker).Link(t.Context(), runDir, filepath.Dir(k.artifactPath(parent, id)))
			if tc.wantErr != "" {
				if _, statErr := os.Stat(k.artifactPath(parent, id)); err == nil || !strings.Contains(err.Error(), tc.wantErr) || statErr != nil {
					t.Errorf("link = %v, want %q and the artifact in place", err, tc.wantErr)
				}

				return
			}

			if err != nil {
				t.Fatal(err)
			}

			moved := []string{k.artifactPath(results, "run")}
			if k.profile && !tc.runEstimate {
				moved = append(moved, Estimate.artifactPath(results, "run"))
			}

			for _, path := range moved {
				if written := readTestArtifact(t, path); !reflect.DeepEqual(written, linked) {
					t.Errorf("%s = %+v, want the linked artifact", path, written)
				}

				if _, err := os.Stat(filepath.Join(filepath.Dir(filepath.Dir(path)), id)); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("stat under the old id = %v, want nothing", err)
				}
			}

			data, _ := os.ReadFile(index)

			var entries executor.EstimateIndex

			_ = json.Unmarshal(data, &entries)

			indexed := len(entries.Entries) == 1 && entries.Entries[0].EstimateID == "run"
			if indexed != tc.wantIndexed || !tc.wantIndexed && string(data) != "{}" {
				t.Errorf("index = %s, want regenerated %t", data, tc.wantIndexed)
			}
		})
	}
}

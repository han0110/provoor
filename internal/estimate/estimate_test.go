package estimate

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ethpandaops/benchmarkoor/pkg/config"
	"github.com/ethpandaops/benchmarkoor/pkg/executor"
	"github.com/google/pprof/profile"
	"google.golang.org/protobuf/proto"

	"github.com/han0110/provoor/internal/docker"
	"github.com/han0110/provoor/internal/docker/dockertest"
	"github.com/han0110/provoor/internal/ereserver"
	"github.com/han0110/provoor/internal/ereserver/api"
)

const (
	suiteHash = "f585281e3fea89a8"
	okTest    = "benchmark/example/test_input.py::test_ok[fork_Amsterdam]"
	failTest  = "benchmark/example/test_input.py::test_fail[fork_Amsterdam]"
)

var elfSHA256 = func() string {
	digest := sha256.Sum256([]byte("guest program"))
	return hex.EncodeToString(digest[:])
}()

func init() {
	dial = func(context.Context, string) (*docker.Host, error) {
		return nil, errors.New("the test has no docker daemon")
	}
}

func TestInterruptSavesAndResumes(t *testing.T) {
	names := make([]string, 6)
	for i := range names {
		names[i] = fmt.Sprintf("benchmark/example/test_input.py::test_%d[fork_Amsterdam]", i)
	}
	results, configPath := writeConfig(t, names...)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server := &fakeEreServer{onRequest: func(count int, r *http.Request) {
		if count == 4 {
			cancel()
			<-r.Context().Done()
		}
	}}
	daemon := fakeDocker(t, server)
	if err := Estimate.Run(ctx, configPath, "", "", 1, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want the cancel", err)
	}
	if got := daemon.Snapshot(); len(got) != 0 {
		t.Errorf("snapshot after the cancel = %v, want empty", got)
	}
	ids := dirNames(t, filepath.Join(results, "estimates"))
	if len(ids) != 1 {
		t.Fatalf("estimates = %v, want one", ids)
	}
	saved := readTestArtifact(t, Estimate.artifactPath(results, ids[0]))
	if len(saved.Tests) != 3 {
		t.Fatalf("the estimate holds %d tests, want 3", len(saved.Tests))
	}

	server.mu.Lock()
	server.requested, server.onRequest = nil, nil
	server.mu.Unlock()
	if err := Estimate.Run(t.Context(), configPath, "", "", 1, io.Discard); err != nil {
		t.Fatal(err)
	}
	var pending []string
	for _, name := range names {
		if saved.Tests[name] == nil {
			pending = append(pending, name)
		}
	}
	server.mu.Lock()
	requested := slices.Sorted(slices.Values(server.requested))
	server.mu.Unlock()
	if !slices.Equal(requested, pending) {
		t.Errorf("the second run asked for %v, want %v", requested, pending)
	}
	resumed := readTestArtifact(t, Estimate.artifactPath(results, ids[0]))
	if got := dirNames(t, filepath.Join(results, "estimates")); !slices.Equal(got, ids) || len(resumed.Tests) != 6 {
		t.Errorf("estimates %v hold %d tests, want %v with 6", got, len(resumed.Tests), ids)
	}
}

func TestMeasure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		kind    Kind
		names   []string
		elf     string
		wantErr string
	}{
		{name: "estimate", kind: Estimate},
		{name: "profile", kind: Profile},
		{name: "transport failure before the first record", kind: Estimate, names: []string{"test_crash"}, wantErr: "status 500"},
		{name: "elf of a configuration", kind: Estimate, elf: "guest.elf", wantErr: "--elf applies only to a run directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := tc.kind
			names := tc.names
			if names == nil {
				names = []string{okTest, longTestName, failTest}
			}
			results, configPath := writeConfig(t, names...)
			daemon := fakeDocker(t, &fakeEreServer{})
			t.Chdir(results)
			err := k.Run(t.Context(), configPath, "", tc.elf, 2, io.Discard)
			if got := daemon.Snapshot(); len(got) != 0 {
				t.Errorf("snapshot after the run = %v, want empty", got)
			}
			if tc.wantErr != "" {
				if _, statErr := os.Stat(k.dir(results, "")); err == nil || !strings.Contains(err.Error(), tc.wantErr) || statErr == nil {
					t.Errorf("run = %v, stat = %v, want %q and no artifact", err, statErr, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			ids := dirNames(t, filepath.Join(results, k.Name+"s"))
			if len(ids) != 1 {
				t.Fatalf("ids = %v, want one", ids)
			}
			match := regexp.MustCompile(`^(\d+)_[0-9a-f]{8}_reth-zisk$`).FindStringSubmatch(ids[0])
			if match == nil {
				t.Fatalf("id %s is not in the run id format", ids[0])
			}
			written := readTestArtifact(t, k.artifactPath(results, ids[0]))
			timestamp, _ := strconv.ParseInt(match[1], 10, 64)
			if _, err := os.Stat(filepath.Join(results, "suites", written.SuiteHash, "summary.json")); err != nil {
				t.Errorf("suite %q has no summary: %v", written.SuiteHash, err)
			}
			if !strings.HasPrefix(written.ImageSHA256, "sha256:") {
				t.Errorf("image digest = %q, want a sha256 digest", written.ImageSHA256)
			}
			want := runArtifact(k, map[string]*ereserver.CostEstimation{okTest: measured(k, okTest), longTestName: measured(k, longTestName)},
				map[string]string{failTest: "guest panicked"})
			want.Timestamp, want.SuiteHash, want.ImageSHA256 = timestamp, written.SuiteHash, written.ImageSHA256
			want.Command = []string{"provoor", k.Name, "config.yaml", "--ere-tag", "0.19.2"}
			if !reflect.DeepEqual(written, want) {
				t.Errorf("artifact = %+v, want %+v", written, want)
			}
			if !k.profile {
				return
			}
			if estimated := readTestArtifact(t, Estimate.artifactPath(results, ids[0])); !reflect.DeepEqual(estimated, want) {
				t.Errorf("estimate = %+v, want the records of the profile %+v", estimated, want)
			}
			path := k.pprofPath(results, ids[0], longTestName)
			if !strings.Contains(path, longTestPath) {
				t.Errorf("pprof path = %s, want the sanitized test name", path)
			}
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o644 {
				t.Fatalf("stat = %v, %v, want a file with mode 0644", info, err)
			}
			compressed, _ := os.ReadFile(path)
			reader, err := gzip.NewReader(bytes.NewReader(compressed))
			if err != nil {
				t.Fatal(err)
			}
			if inflated, err := io.ReadAll(reader); err != nil || !bytes.Equal(inflated, servedPprof(longTestName)) {
				t.Errorf("pprof = %x, %v, want the served pprof", inflated, err)
			}
			for _, name := range []string{okTest, failTest} {
				_, err := os.Stat(k.pprofPath(results, ids[0], name))
				if (name == okTest) != (err == nil) {
					t.Errorf("stat pprof of %s = %v", name, err)
				}
			}
		})
	}
}

func TestRunDirectory(t *testing.T) {
	complete := runArtifact(Estimate, map[string]*ereserver.CostEstimation{okTest: {Cost: map[string]uint64{"main": 1}}}, nil)
	earlier := *complete
	earlier.Timestamp, earlier.Command, earlier.Metadata.Labels = 1788831226, nil, map[string]string{"zkvm": "zisk"}
	otherSuite := earlier
	otherSuite.SuiteHash = "0c1d2e3f4a5b6c7d"
	otherImage := earlier
	otherImage.Image = "ghcr.io/eth-act/ere/ere-server-zisk:0.19.0"
	recorded := earlier
	recorded.ImageSHA256 = "sha256:8f2c"
	withDigest := *complete
	withDigest.ImageSHA256 = recorded.ImageSHA256
	otherELF := *complete
	otherELF.ELFURL, otherELF.Command = "other.elf", []string{"provoor", "estimate", "runs/run", "--ere-tag", "0.19.2", "--elf", "other.elf"}
	for _, tc := range []struct {
		name    string
		kind    Kind
		names   []string
		seeds   map[string]*artifact
		elf     string
		want    *artifact
		wantErr string
	}{
		{name: "reuses a complete sibling", seeds: map[string]*artifact{"estimates/earlier-run": &earlier}, want: complete},
		{name: "refreshes the header of a complete estimate", seeds: map[string]*artifact{"estimates/run": &recorded}, want: &withDigest},
		{name: "replaces the elf of the run", seeds: map[string]*artifact{"estimates/run": &earlier}, elf: "other.elf", want: &otherELF},
		{name: "rejects an artifact of another image", seeds: map[string]*artifact{"estimates/run": &otherImage}, wantErr: "holds records of image " + otherImage.Image},
		{name: "reuses no sibling of another suite", seeds: map[string]*artifact{"estimates/earlier-run": &otherSuite}, wantErr: "summary.json"},
		{name: "rejects a test name outside the profile", kind: Profile, names: []string{okTest, "../escape"}, wantErr: `test name "../escape"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := cmp.Or(tc.kind, Estimate)
			names := tc.names
			if names == nil {
				names = []string{okTest}
			}
			results, runDir := writeRun(t, "v1.3.1-alpha", names...)
			for dir, seed := range tc.seeds {
				writeTestArtifact(t, filepath.Join(results, dir, "result.estimate.json"), seed)
			}
			if tc.elf != "" {
				if err := os.Rename(filepath.Join(results, "guest.elf"), filepath.Join(results, tc.elf)); err != nil {
					t.Fatal(err)
				}
			}
			t.Chdir(results)
			path := k.artifactPath(results, "run")
			before, _ := os.ReadFile(path)
			err := k.Run(t.Context(), runDir, "", tc.elf, 1, io.Discard)
			if tc.wantErr != "" {
				after, _ := os.ReadFile(path)
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || !bytes.Equal(before, after) {
					t.Errorf("run = %v, want %q and the artifact unchanged", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if written := readTestArtifact(t, path); !reflect.DeepEqual(written, tc.want) {
				t.Errorf("artifact = %+v, want %+v", written, tc.want)
			}
		})
	}
}

func TestProfileRunDirectory(t *testing.T) {
	const estimatedTest = "benchmark/example/test_input.py::test_estimated[fork_Amsterdam]"
	own := runArtifact(Profile, map[string]*ereserver.CostEstimation{okTest: {Cost: map[string]uint64{"main": 1}}}, map[string]string{failTest: "guest panicked"})
	earlier := *own
	earlier.Timestamp, earlier.Failures = 1788831226, nil
	earlier.Tests = map[string]*ereserver.CostEstimation{longTestName: {Cost: map[string]uint64{"main": 2}}}
	want := *own
	want.Tests = map[string]*ereserver.CostEstimation{okTest: own.Tests[okTest], longTestName: earlier.Tests[longTestName]}
	// The estimate holds a test that the profile lacks, and the other outcome
	// of each test that the profile holds.
	interchangeable := *own
	interchangeable.Command = nil
	interchangeable.Tests = map[string]*ereserver.CostEstimation{estimatedTest: {Cost: map[string]uint64{"main": 3}}, failTest: {Cost: map[string]uint64{"main": 4}}}
	interchangeable.Failures = map[string]string{okTest: "guest panicked"}
	merged := want
	merged.Tests = maps.Clone(want.Tests)
	merged.Tests[estimatedTest] = interchangeable.Tests[estimatedTest]
	otherImage := interchangeable
	otherImage.Image = "ghcr.io/eth-act/ere/ere-server-zisk:0.19.0"
	for _, tc := range []struct {
		name         string
		estimate     *artifact
		wantEstimate *artifact
	}{
		{name: "no estimate", wantEstimate: &want},
		{name: "interchangeable estimate", estimate: &interchangeable, wantEstimate: &merged},
		{name: "estimate of another image", estimate: &otherImage, wantEstimate: &otherImage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			results, runDir := writeRun(t, "v1.3.1-alpha", okTest, longTestName, failTest)
			writeTestArtifact(t, Profile.artifactPath(results, "run"), own)
			writeTestArtifact(t, Profile.artifactPath(results, "earlier-run"), &earlier)
			if tc.estimate != nil {
				writeTestArtifact(t, Estimate.artifactPath(results, "run"), tc.estimate)
			}
			writeFiles(t, map[string]string{
				Profile.pprofPath(results, "run", okTest):               "own profile",
				Profile.pprofPath(results, "earlier-run", longTestName): "earlier profile",
				// An interrupted run left this pprof file without its record.
				Profile.pprofPath(results, "run", longTestName): "stale profile",
			})
			t.Chdir(results)
			if err := Profile.Run(t.Context(), runDir, "", "", 1, io.Discard); err != nil {
				t.Fatal(err)
			}
			if written := readTestArtifact(t, Profile.artifactPath(results, "run")); !reflect.DeepEqual(written, &want) {
				t.Errorf("profile = %+v, want %+v", written, &want)
			}
			if written := readTestArtifact(t, Estimate.artifactPath(results, "run")); !reflect.DeepEqual(written, tc.wantEstimate) {
				t.Errorf("estimate = %+v, want %+v", written, tc.wantEstimate)
			}
			source, _ := os.Stat(Profile.pprofPath(results, "earlier-run", longTestName))
			linked, _ := os.Stat(Profile.pprofPath(results, "run", longTestName))
			if !os.SameFile(source, linked) {
				t.Error("the reused pprof file is not a hard link of the earlier one")
			}
			if kept, _ := os.ReadFile(Profile.pprofPath(results, "run", okTest)); string(kept) != "own profile" {
				t.Errorf("pprof = %q, want the own profile", kept)
			}
		})
	}
}

func TestStatus(t *testing.T) {
	recorded := &artifact{
		Tests:    map[string]*ereserver.CostEstimation{"profiled": {}, "unfiled": {}, "outside the run": {}},
		Failures: map[string]string{"failed": "guest panicked"},
	}
	for _, tc := range []struct {
		kind        Kind
		zkvmVersion string
		want        string
	}{
		{Profile, "v1.3.2-alpha", `{"supported":true,"tests":4,"failures":1,"pending":1,"missing_files":1}`},
		{Profile, "v1.3.0-alpha", `{"supported":false,"tests":4,"failures":1,"pending":1,"missing_files":1}`},
		{Estimate, "v1.3.0-alpha", `{"supported":true,"tests":4,"failures":1,"pending":1,"missing_files":0}`},
	} {
		results, runDir := writeRun(t, tc.zkvmVersion, "profiled", "unfiled", "failed", "pending")
		writeTestArtifact(t, tc.kind.artifactPath(results, "run"), recorded)
		writeFiles(t, map[string]string{Profile.pprofPath(results, "run", "profiled"): "profile"})
		var output bytes.Buffer
		// A shell glob of run directories ends each path in a slash.
		if err := tc.kind.Status(runDir+"/", &output); err != nil || strings.TrimSpace(output.String()) != tc.want {
			t.Errorf("%s status of %s = %s, %v, want %s", tc.kind.Name, tc.zkvmVersion, output.String(), err, tc.want)
		}
	}
}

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
		{name: "estimate", wantIndexed: true},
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
				Tests:    map[string]*ereserver.CostEstimation{okTest: {Cost: map[string]uint64{"main": 1}}},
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
			err := k.Link(t.Context(), runDir, filepath.Dir(k.artifactPath(parent, id)), io.Discard)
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

func TestWriteArtifact(t *testing.T) {
	peakHeapBytes := uint64(4096)
	path := filepath.Join(t.TempDir(), "result.estimate.json")
	writeTestArtifact(t, path, &artifact{
		Timestamp:   1790390784,
		SuiteHash:   suiteHash,
		Instance:    instance{ID: "reth-zisk", Client: "provoor"},
		Metadata:    config.MetadataConfig{Labels: map[string]string{"zkvm": "zisk"}},
		Zkvm:        "zisk",
		Image:       "ghcr.io/eth-act/ere/ere-server-zisk:0.19.2",
		ImageSHA256: "sha256:8f2c",
		Command:     []string{"provoor", "estimate"},
		ELFURL:      "guest.elf",
		ELFSHA256:   "1b0d",
		Tests:       map[string]*ereserver.CostEstimation{okTest: {Cost: map[string]uint64{"main": 1}, PeakHeapBytes: &peakHeapBytes}},
		Failures:    map[string]string{failTest: "guest panicked"},
	})
	want := `{"timestamp":1790390784,"suite_hash":"f585281e3fea89a8","instance":{"id":"reth-zisk","client":"provoor"},` +
		`"metadata":{"labels":{"zkvm":"zisk"}},"zkvm":"zisk","image":"ghcr.io/eth-act/ere/ere-server-zisk:0.19.2",` +
		`"image_sha256":"sha256:8f2c","command":["provoor","estimate"],"elf_url":"guest.elf","elf_sha256":"1b0d",` +
		`"tests":{"` + okTest + `":{"cost":{"main":1},"peak_heap_bytes":4096}},"failures":{"` + failTest + `":"guest panicked"}}`
	var indented bytes.Buffer
	_ = json.Indent(&indented, []byte(want), "", "  ")
	if written, err := os.ReadFile(path); err != nil || string(written) != indented.String()+"\n" {
		t.Errorf("artifact = %s, %v, want %s", written, err, indented.String())
	}
}

// longTestName has a last component of 283 bytes, more than the 200 bytes of
// maxResultPathComponent and the 255 bytes of an ext4 file name.
const longTestName = "benchmark/stateful/bloatnet/test_bloatnet.py::test_bloatnet_balance_extcodesize[fork_Amsterdam-blockchain_test_engine_x-benchmark-gas-value_60M-bloatnet_contract_0x0000000000000000000000000000000000000001-storage_slots_1000000-access_pattern_sequential-warm_slots_true-cold_accounts_250000-fill_strategy_random]"

// longTestPath is longTestName after sanitizeResultPath. Python gives its last
// component as component[:183] + "-" + hashlib.sha256(component).hexdigest()[:16].
const longTestPath = "benchmark/stateful/bloatnet/test_bloatnet.py::test_bloatnet_balance_extcodesize[fork_Amsterdam-blockchain_test_engine_x-benchmark-gas-value_60M-bloatnet_contract_0x0000000000000000000000000000000000000001-storag-96219975f54db213"

// fakeEreServer answers both RPCs of an ere-server. The input of a test is its
// name. A name with "fail" is a guest failure, a name with "crash" a transport
// failure, and any other name costs its length.
type fakeEreServer struct {
	mu        sync.Mutex
	requested []string
	onRequest func(count int, r *http.Request)
}

func (s *fakeEreServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" {
		return
	}
	raw, err := io.ReadAll(r.Body)
	// Both requests share one wire format.
	var request api.ProfileRequest
	if err == nil {
		err = proto.Unmarshal(raw, &request)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	name := string(request.InputStdin)
	s.mu.Lock()
	s.requested = append(s.requested, name)
	count, onRequest := len(s.requested), s.onRequest
	s.mu.Unlock()
	if onRequest != nil {
		onRequest(count, r)
	}
	failed := strings.Contains(name, "fail")
	if strings.Contains(name, "crash") {
		http.Error(w, "prover died", http.StatusInternalServerError)
		return
	}
	var response proto.Message
	switch {
	case strings.HasSuffix(r.URL.Path, "/Profile") && failed:
		response = &api.ProfileResponse{Result: &api.ProfileResponse_Err{Err: "guest panicked"}}
	case strings.HasSuffix(r.URL.Path, "/Profile"):
		response = &api.ProfileResponse{Result: &api.ProfileResponse_Ok{Ok: &api.ProfileOk{
			Pprof: servedPprof(name), PeakHeapBytes: 4096, PeakStackBytes: 512,
		}}}
	case failed:
		response = &api.ExecuteEstimatedCostResponse{Result: &api.ExecuteEstimatedCostResponse_Err{Err: "guest panicked"}}
	default:
		response = &api.ExecuteEstimatedCostResponse{Result: &api.ExecuteEstimatedCostResponse_Ok{Ok: &api.ExecuteEstimatedCostOk{
			Cost: map[string]uint64{"main": uint64(len(name))},
		}}}
	}
	body, _ := proto.Marshal(response)
	_, _ = w.Write(body)
}

// servedPprof is the pprof profile that fakeEreServer serves for a test.
func servedPprof(name string) []byte {
	pprof := &profile.Profile{
		SampleType: []*profile.ValueType{{Type: "cost.main"}},
		Sample:     []*profile.Sample{{Value: []int64{int64(len(name))}}},
	}
	var encoded bytes.Buffer
	_ = pprof.WriteUncompressed(&encoded)
	return encoded.Bytes()
}

// measured is the record of kind k for a test that fakeEreServer measures.
func measured(k Kind, name string) *ereserver.CostEstimation {
	cost := &ereserver.CostEstimation{Cost: map[string]uint64{"main": uint64(len(name))}}
	if k.profile {
		peakHeapBytes, peakStackBytes := uint64(4096), uint64(512)
		cost.PeakHeapBytes, cost.PeakStackBytes = &peakHeapBytes, &peakStackBytes
	}
	return cost
}

// fakeDocker makes dial reach a fake daemon whose containers serve the
// handler on the port of their --port argument.
func fakeDocker(t *testing.T, handler http.Handler) *dockertest.Daemon {
	t.Helper()
	daemon := dockertest.New()
	daemon.OnRun(dockertest.ServeOnPort(t, handler))
	previous := dial
	dial = func(context.Context, string) (*docker.Host, error) { return docker.New("", daemon), nil }
	t.Cleanup(func() { dial = previous })
	return daemon
}

// writeConfig writes a benchmarkoor configuration of one zisk instance, the
// guest ELF, and a fixture for each test into a new results directory.
func writeConfig(t *testing.T, names ...string) (results, configPath string) {
	t.Helper()
	results = t.TempDir()
	configPath = filepath.Join(results, "config.yaml")
	writeFiles(t, map[string]string{
		filepath.Join(results, "guest.elf"): "guest program",
		configPath: `runner:
  benchmark:
    results_dir: ` + results + `
    tests:
      source:
        eest_fixtures:
          local_fixtures_dir: ` + writeFixtures(t, names...) + `
          fixtures_subdir: blockchain_tests
  instances:
    - id: reth-zisk
      client: provoor
      metadata:
        labels:
          zkvm: zisk
          zkvm_version: v1.3.1-alpha
      extra_args:
        - --elf=` + filepath.Join(results, "guest.elf") + `
`,
	})
	return results, configPath
}

// writeRun writes the guest ELF and a run of the tests into a new results
// directory.
func writeRun(t *testing.T, zkvmVersion string, names ...string) (results, runDir string) {
	t.Helper()
	results = t.TempDir()
	runDir = filepath.Join(results, "runs", "run")
	writeFiles(t, map[string]string{
		filepath.Join(results, "guest.elf"): "guest program",
		filepath.Join(runDir, "config.json"): fmt.Sprintf(`{"timestamp": 1790390784, "suite_hash": %q,
			"instance": {"id": "reth-zisk", "client": "provoor", "extra_args": ["--elf=%s"]},
			"metadata": {"labels": {"zkvm": "zisk", "zkvm_version": %q}}}`, suiteHash, filepath.Join(results, "guest.elf"), zkvmVersion),
		filepath.Join(runDir, "result.json"): `{"tests": {"` + strings.Join(names, `": {}, "`) + `": {}}}`,
	})
	return results, runDir
}

// runArtifact is the artifact of kind k that the run of writeRun with zkvm
// version v1.3.1-alpha gets.
func runArtifact(k Kind, tests map[string]*ereserver.CostEstimation, failures map[string]string) *artifact {
	if failures == nil {
		failures = map[string]string{}
	}
	return &artifact{
		Timestamp: 1790390784,
		SuiteHash: suiteHash,
		Instance:  instance{ID: "reth-zisk", Client: "provoor"},
		Metadata:  config.MetadataConfig{Labels: map[string]string{"zkvm": "zisk", "zkvm_version": "v1.3.1-alpha"}},
		Zkvm:      "zisk",
		Image:     "ghcr.io/eth-act/ere/ere-server-zisk:0.19.2",
		Command:   []string{"provoor", k.Name, "runs/run", "--ere-tag", "0.19.2", "--elf", "guest.elf"},
		ELFURL:    "guest.elf",
		ELFSHA256: elfSHA256,
		Tests:     tests,
		Failures:  failures,
	}
}

func writeFiles(t *testing.T, files map[string]string) {
	t.Helper()
	for path, content := range files {
		if err := writeFile(path, []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
}

func writeTestArtifact(t *testing.T, path string, result *artifact) {
	t.Helper()
	if err := writeArtifact(path, result); err != nil {
		t.Fatal(err)
	}
}

func readTestArtifact(t *testing.T, path string) *artifact {
	t.Helper()
	result, err := readArtifact(path)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func dirNames(t *testing.T, dir string) (names []string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

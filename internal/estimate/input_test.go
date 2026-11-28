package estimate

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/ethpandaops/benchmarkoor/pkg/config"
	"github.com/ethpandaops/benchmarkoor/pkg/eest"
	"github.com/ethpandaops/benchmarkoor/pkg/executor"
)

// An empty want is an error.
func TestParseRunConfig(t *testing.T) {
	for _, tc := range []struct{ name, config, want string }{
		{"elf as one argument", `{"instance": {"extra_args": ["--zkvm=openvm", "--elf=https://example.com/guest.elf"]}, "metadata": {"labels": {"zkvm": "openvm"}}}`, "https://example.com/guest.elf"},
		{"elf as two arguments", `{"instance": {"extra_args": ["--elf", "/guests/guest.elf", "--zkvm=zisk"]}, "metadata": {"labels": {"zkvm": "zisk"}}}`, "/guests/guest.elf"},
		{"no zkvm label", `{"instance": {"extra_args": ["--elf=guest.elf"]}, "metadata": {"labels": {"stateless_validator": "reth"}}}`, ""},
		{"no elf argument", `{"instance": {"extra_args": ["--zkvm=openvm"]}, "metadata": {"labels": {"zkvm": "openvm"}}}`, ""},
		{"elf without a value", `{"instance": {"extra_args": ["--elf"]}, "metadata": {"labels": {"zkvm": "openvm"}}}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if run, err := parseRunConfig([]byte(tc.config)); (err == nil) != (tc.want != "") || err == nil && run.ELFSource != tc.want {
				t.Errorf("config = %+v, %v, want elf %q", run, err, tc.want)
			}
		})
	}
}

func TestStatelessInput(t *testing.T) {
	cases := []struct {
		name    string
		blocks  string
		want    []byte
		wantErr error
	}{
		{name: "last block wins", blocks: `[{"statelessInputBytes": "0xaabb"}, {"statelessInputBytes": "0xccdd"}]`, want: []byte{0xcc, 0xdd}},
		{name: "no blocks", blocks: `[]`, wantErr: errNoBlocks},
		{name: "empty input", blocks: `[{"statelessInputBytes": "0x"}]`, wantErr: eest.ErrNoStatelessInput},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixtures, err := eest.ParseFixtureFile([]byte(fixtureFile(tc.blocks)))
			if err != nil {
				t.Fatal(err)
			}
			if got, err := statelessInput(fixtures[fixtureName]); !errors.Is(err, tc.wantErr) || !reflect.DeepEqual(got, tc.want) {
				t.Errorf("input = %x, %v, want %x, %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

// fixtureName is the pytest node id of the fixture the tests parse, which the
// test name drops the leading directory of.
const fixtureName = "tests/benchmark/example/test_input.py::test_input[fork_Amsterdam]"

// fixtureFile is one fixture file holding one blockchain-test fixture.
func fixtureFile(blocks string) string {
	return `{"` + fixtureName + `": {"_info": {"fixture-format": "blockchain_test"}, "blocks": ` + blocks + `}}`
}

func TestPrepareSuite(t *testing.T) {
	fixtures := writeFixtures(t, suiteTests...)
	filter, want := "regex:test_input.*30M", []string{suiteTests[1]}
	results := t.TempDir()
	cfg := &config.Config{Runner: config.RunnerConfig{Benchmark: config.BenchmarkConfig{
		ResultsDir: results,
		Tests: config.TestsConfig{
			Filter: filter,
			Source: config.SourceConfig{EESTFixtures: &config.EESTFixturesSource{
				LocalFixturesDir: fixtures,
				FixturesSubdir:   "blockchain_tests",
			}},
		},
	}}}
	suite, err := prepareSuite(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(suite.names, want) {
		t.Errorf("names = %v, want %v", suite.names, want)
	}
	if suite.fixtures != filepath.Join(fixtures, "blockchain_tests") {
		t.Errorf("fixtures = %s, want the blockchain_tests directory", suite.fixtures)
	}
	if !regexp.MustCompile(`^[0-9a-f]{16}$`).MatchString(suite.hash) {
		t.Errorf("hash = %q, want 16 hex digits", suite.hash)
	}
	data, err := os.ReadFile(filepath.Join(results, "suites", suite.hash, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var summary executor.SuiteInfo
	if err := json.Unmarshal(data, &summary); err != nil {
		t.Fatal(err)
	}
	summarized := make([]string, len(summary.Tests))
	for i, test := range summary.Tests {
		summarized[i] = test.Name
	}
	if summary.Hash != suite.hash || summary.Filter != filter || !slices.Equal(summarized, want) {
		t.Errorf("summary holds hash %s, filter %q, and tests %v, want %s, %q, and %v",
			summary.Hash, summary.Filter, summarized, suite.hash, filter, want)
	}
}

// suiteTests are tests in name order.
var suiteTests = []string{
	"benchmark/example/test_input.py::test_input[fork_Amsterdam-blockchain_test-benchmark-gas-value_10M]",
	"benchmark/example/test_input.py::test_input[fork_Amsterdam-blockchain_test-benchmark-gas-value_30M]",
	"benchmark/example/test_other.py::test_other[fork_Amsterdam-blockchain_test-benchmark-gas-value_10M]",
}

// writeFixtures writes a local EEST fixtures directory whose blockchain_tests
// directory holds a stateless fixture for each test. The input of a test is
// its name.
func writeFixtures(t *testing.T, names ...string) string {
	t.Helper()
	fixtures := make([]string, len(names))
	for i, name := range names {
		fixtures[i] = fmt.Sprintf(`"tests/%s": {"_info": {"fixture-format": "blockchain_test"},
			"blocks": [{"blockHeader": {"number": "0x1", "gasUsed": "0x1", "hash": "0x%02x"},
			"statelessInputBytes": "0x%x", "statelessOutputBytes": "0x01"}]}`, name, i, name)
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "blockchain_tests"), 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "blockchain_tests", "example.json")
	if err := os.WriteFile(file, []byte("{"+strings.Join(fixtures, ",")+"}"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

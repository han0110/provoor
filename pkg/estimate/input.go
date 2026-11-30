package estimate

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ethpandaops/benchmarkoor/pkg/config"
	"github.com/ethpandaops/benchmarkoor/pkg/eest"
	"github.com/ethpandaops/benchmarkoor/pkg/executor"
	"github.com/sirupsen/logrus"
)

// runInstance keeps extra_args out of the artifact, which embeds only instance.
type runInstance struct {
	instance
	ExtraArgs []string `json:"extra_args"`
}

type runConfig struct {
	Timestamp int64                 `json:"timestamp"`
	SuiteHash string                `json:"suite_hash"`
	Instance  runInstance           `json:"instance"`
	Metadata  config.MetadataConfig `json:"metadata"`
	ELFSource string                `json:"-"`

	dir string
}

func readRunConfig(dir string) (*runConfig, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}

	path := filepath.Join(dir, "config.json")

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	run, err := parseRunConfig(data)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}

	run.dir = dir

	return run, nil
}

func (r *runConfig) resultsDir() string { return filepath.Dir(filepath.Dir(r.dir)) }

func (r *runConfig) id() string { return filepath.Base(r.dir) }

func parseRunConfig(data []byte) (*runConfig, error) {
	run := &runConfig{}
	if err := json.Unmarshal(data, run); err != nil {
		return nil, err
	}

	if run.Metadata.Labels["zkvm"] == "" {
		return nil, errors.New("metadata.labels holds no zkvm label")
	}

	var err error
	if run.ELFSource, err = elfSource(run.Instance.ExtraArgs); err != nil {
		return nil, err
	}

	return run, nil
}

func elfSource(args []string) (string, error) {
	for i, arg := range args {
		if source, ok := strings.CutPrefix(arg, "--elf="); ok {
			return source, nil
		}

		if arg == "--elf" && i+1 < len(args) {
			return args[i+1], nil
		}
	}

	return "", errors.New("instance.extra_args holds no --elf argument")
}

func readTestNames(runDir string) ([]string, error) {
	path := filepath.Join(runDir, "result.json")

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var result executor.RunResult
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}

	return slices.Sorted(maps.Keys(result.Tests)), nil
}

func prepareFixtures(ctx context.Context, resultsDir, suiteHash string) (string, error) {
	data, err := os.ReadFile(filepath.Join(resultsDir, "suites", suiteHash, "summary.json"))
	if err != nil {
		return "", err
	}

	var summary struct {
		Source struct {
			EEST *executor.EESTSourceInfo `json:"eest"`
		} `json:"source"`
	}

	err = json.Unmarshal(data, &summary)
	if err != nil {
		return "", fmt.Errorf("reading the summary of suite %s: %w", suiteHash, err)
	}

	if summary.Source.EEST == nil {
		return "", fmt.Errorf("suite %s was not filled from EEST fixtures", suiteHash)
	}

	cacheDir, err := (&config.Config{}).ResolveCacheDir()
	if err != nil {
		return "", err
	}

	source := executor.NewEESTSource(discardLogger(), eestSourceConfig(summary.Source.EEST), cacheDir, nil, "")

	prepared, err := source.Prepare(ctx)
	if err != nil {
		return "", err
	}

	return prepared.BasePath, nil
}

type preparedSuite struct {
	names    []string
	fixtures string
	hash     string
}

// prepareSuite writes suites/<hash>/ from the inputs that benchmarkoor run gives its executor.
func prepareSuite(ctx context.Context, cfg *config.Config) (*preparedSuite, error) {
	benchmark := &cfg.Runner.Benchmark

	filter, err := executor.CompileFilter(benchmark.Tests.Filter)
	if err != nil {
		return nil, err
	}

	cacheDir, err := cfg.ResolveCacheDir()
	if err != nil {
		return nil, err
	}

	log := discardLogger()
	source := executor.NewEESTSource(log, benchmark.Tests.Source.EESTFixtures, cacheDir, filter, cfg.Runner.GitHubToken)

	prepared, err := source.Prepare(ctx)
	if err != nil {
		return nil, err
	}

	hash, err := executor.ComputeSuiteHash(prepared)
	if err != nil {
		return nil, err
	}

	sourceInfo, err := source.GetSourceInfo()
	if err != nil {
		return nil, err
	}

	info := &executor.SuiteInfo{Hash: hash, Source: sourceInfo, Filter: benchmark.Tests.Filter}
	if len(benchmark.Tests.Metadata.Labels) > 0 {
		info.Metadata = &benchmark.Tests.Metadata
	}
	// A nil owner leaves each file to the calling user.
	err = executor.CreateSuiteOutput(log, benchmark.ResultsDir, hash, info, prepared, nil,
		benchmark.ResultsUpload.GetMaxPreRunUploadSize())
	if err != nil {
		return nil, err
	}

	names := make([]string, len(prepared.Tests))
	for i, test := range prepared.Tests {
		names[i] = test.Name
	}

	return &preparedSuite{names: names, fixtures: prepared.BasePath, hash: hash}, nil
}

func discardLogger() *logrus.Logger {
	log := logrus.New()
	log.SetOutput(io.Discard)

	return log
}

// Only the remote modes of a fixtures source can prepare again on this host.
func eestSourceConfig(info *executor.EESTSourceInfo) *config.EESTFixturesSource {
	var fixturesURL []string
	if info.FixturesURL != "" {
		fixturesURL = strings.Split(info.FixturesURL, ",")
	}

	return &config.EESTFixturesSource{
		GitHubRepo:            info.GitHubRepo,
		GitHubRelease:         info.GitHubRelease,
		FixturesURL:           fixturesURL,
		FixturesURLParts:      info.FixturesURLParts,
		FixturesSubdir:        info.FixturesSubdir,
		R2BucketURL:           info.R2BucketURL,
		R2BucketStartingBlock: info.R2BucketStartingBlock,
		R2BucketBlocks:        info.R2BucketBlocks,
	}
}

// One file holds several fixtures, keyed by the pytest node id of the test name.
func walkFixtures(ctx context.Context, dir string, pending map[string]struct{}, jobs chan<- job) error {
	missing := maps.Clone(pending)

	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".json") {
			return err
		}

		data, err := os.ReadFile(path) //nolint:gosec // The fixtures directory is a cache that benchmarkoor fills for this user.
		if err != nil {
			return err
		}

		fixtures, err := eest.ParseFixtureFile(data)
		if err != nil {
			// The directory also holds other shapes, such as the genesis groups of a stateful fill.
			return nil //nolint:nilerr // A file of another shape holds no test, so the walk skips it.
		}

		for key, fixture := range fixtures {
			name := strings.TrimPrefix(key, "tests/")
			if _, ok := missing[name]; !ok {
				continue
			}

			stdin, err := statelessInput(fixture)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}

			delete(missing, name)

			select {
			case jobs <- job{name: name, stdin: stdin}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		return nil
	})
	if err != nil {
		return err
	}

	if len(missing) > 0 {
		return fmt.Errorf("%s holds no fixture for %d tests, such as %s",
			dir, len(missing), slices.Sorted(maps.Keys(missing))[0])
	}

	return nil
}

var errNoBlocks = errors.New("fixture has no blocks")

// The benchmark block is the last one. Its bytes reach the zkVM as they are.
func statelessInput(fixture *eest.Fixture) ([]byte, error) {
	if len(fixture.Blocks) == 0 {
		return nil, errNoBlocks
	}

	input := fixture.Blocks[len(fixture.Blocks)-1].StatelessInputBytes
	if input == "" || input == "0x" {
		return nil, eest.ErrNoStatelessInput
	}

	return hex.DecodeString(strings.TrimPrefix(input, "0x"))
}

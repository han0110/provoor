package estimate

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/ethpandaops/benchmarkoor/pkg/config"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/ereserver"
)

// Run measures each pending test of target, a run directory or a benchmarkoor configuration, and saves the
// results. It writes the id of each new result of a configuration and the ere-server log to output.
func (r *Runner) Run(ctx context.Context, target, ereTag, elfURL string, concurrency int, output io.Writer) error {
	if concurrency < 1 {
		return fmt.Errorf("concurrency %d is not a positive count", concurrency)
	}

	info, err := os.Stat(target)
	if err != nil {
		return err
	}

	if !info.IsDir() {
		if elfURL != "" {
			return errors.New("--elf applies only to a run directory, since a configuration names the ELF of each instance")
		}

		return r.runInstances(ctx, target, ereTag, concurrency, output)
	}

	run, err := readRunConfig(target)
	if err != nil {
		return err
	}

	names, err := readTestNames(run.dir)
	if err != nil {
		return err
	}

	resultsDir, id := run.resultsDir(), run.id()
	path := r.kind.artifactPath(resultsDir, id)

	result, err := readArtifact(path)
	if err != nil {
		return err
	}

	started, elf, err := r.newArtifact(ctx, run.Metadata.Labels, ereTag, cmp.Or(elfURL, run.ELFSource), run.dir)
	if err != nil {
		return err
	}

	if len(result.Tests)+len(result.Failures) > 0 && (result.Image != started.Image || result.ELFSHA256 != started.ELFSHA256) {
		return fmt.Errorf("%s holds records of image %s and elf %s, not of image %s and elf %s, so remove it to %s again",
			path, result.Image, result.ELFSHA256, started.Image, started.ELFSHA256, r.kind.Name)
	}

	started.Timestamp, started.SuiteHash, started.Instance, started.Metadata = run.Timestamp, run.SuiteHash, run.Instance.instance, run.Metadata
	started.Command = append(started.Command, "--elf", started.ELFURL)
	started.ImageSHA256, started.Tests, started.Failures = result.ImageSHA256, result.Tests, result.Failures

	return r.newProgress(resultsDir, id, started, output).complete(ctx, names, elf, func() (string, error) {
		return prepareFixtures(ctx, resultsDir, run.SuiteHash)
	}, concurrency)
}

func (r *Runner) runInstances(ctx context.Context, path, ereTag string, concurrency int, output io.Writer) error {
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}

	if cfg.Runner.Benchmark.Tests.Source.EESTFixtures == nil {
		return errors.New("runner.benchmark.tests.source.eest_fixtures is not set, and only EEST fixtures carry stateless inputs")
	}
	// Each instance resolves its image and ELF before the fixture work, so a typo fails fast.
	started := make([]*artifact, len(cfg.Runner.Instances))

	elfs := make([][]byte, len(cfg.Runner.Instances))
	for i := range cfg.Runner.Instances {
		clientInstance := &cfg.Runner.Instances[i]

		var source string

		source, err = elfSource(clientInstance.ExtraArgs)
		if err == nil {
			started[i], elfs[i], err = r.newArtifact(ctx, cfg.GetMetadataLabels(clientInstance), ereTag, source, path)
		}

		if err != nil {
			return fmt.Errorf("instance %s: %w", clientInstance.ID, err)
		}

		started[i].Instance = instance{ID: clientInstance.ID, Client: clientInstance.Client}
	}

	suite, err := prepareSuite(ctx, cfg)
	if err != nil {
		return err
	}

	resultsDir := cfg.Runner.Benchmark.ResultsDir

	for i, s := range started {
		s.SuiteHash = suite.hash

		id, result, err := r.kind.continuation(resultsDir, s)
		if err != nil {
			return err
		}

		if result == nil {
			var random [4]byte

			_, _ = rand.Read(random[:])
			s.Timestamp = time.Now().Unix()
			id, result = fmt.Sprintf("%d_%s_%s", s.Timestamp, hex.EncodeToString(random[:]), s.Instance.ID), s
		}

		// The id is data on stdout, since a later link names the result by it.
		fmt.Fprintf(output, "%s: %s\n", r.kind.Name, id)

		result.Command = s.Command

		p := r.newProgress(resultsDir, id, result, output)
		if err := p.complete(ctx, suite.names, elfs[i], func() (string, error) { return suite.fixtures, nil }, concurrency); err != nil {
			return err
		}
	}

	return nil
}

func (r *Runner) newProgress(resultsDir, id string, result *artifact, output io.Writer) *progress {
	return &progress{
		Kind:       r.kind,
		dial:       r.dial,
		logger:     r.logger.With(slog.String("id", id)),
		resultsDir: resultsDir,
		id:         id,
		result:     result,
		output:     output,
	}
}

func (r *Runner) newArtifact(ctx context.Context, labels map[string]string, ereTag, source, target string) (*artifact, []byte, error) {
	zkvm := labels["zkvm"]
	if zkvm == "" {
		return nil, nil, errors.New("metadata.labels holds no zkvm label")
	}

	tag := ereTag
	if tag == "" {
		var err error
		if tag, err = ereserver.Tag(zkvm, labels["zkvm_version"], r.kind.profile); err != nil {
			return nil, nil, fmt.Errorf("%w, so pass --ere-tag to select one", err)
		}
	}

	elf, err := deploy.ResolveSource(ctx, source)
	if err != nil {
		return nil, nil, err
	}

	return &artifact{
		Metadata:  config.MetadataConfig{Labels: labels},
		Zkvm:      zkvm,
		Image:     ereserver.Image(zkvm, tag),
		Command:   []string{"provoor", r.kind.Name, filepath.Clean(relativeToWorkingDir(target)), "--ere-tag", tag},
		ELFURL:    relativeToWorkingDir(source),
		ELFSHA256: digestELF(elf),
		Tests:     map[string]*ereserver.CostEstimation{},
		Failures:  map[string]string{},
	}, elf, nil
}

// digestELF returns the SHA-256 digest of elf in hex, the form that identifies the ELF of an artifact.
func digestELF(elf []byte) string {
	digest := sha256.Sum256(elf)

	return hex.EncodeToString(digest[:])
}

// relativeToWorkingDir keeps a home path out of the published artifact.
func relativeToWorkingDir(path string) string {
	if workingDir, err := os.Getwd(); err == nil && filepath.IsAbs(path) {
		if relative, err := filepath.Rel(workingDir, path); err == nil {
			return relative
		}
	}

	return path
}

// Package estimate measures the proving cost of each test of a benchmark run in an ere-server.
package estimate

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/ethpandaops/benchmarkoor/pkg/config"
	"github.com/ethpandaops/benchmarkoor/pkg/executor"
	"golang.org/x/sync/errgroup"

	"github.com/han0110/provoor/internal/deploy"
	"github.com/han0110/provoor/internal/docker"
	"github.com/han0110/provoor/internal/ereserver"
)

const progressInterval = 50

var dial = docker.Dial

type Kind struct {
	Name    string
	profile bool
}

var (
	Estimate = Kind{Name: "estimate"}
	Profile  = Kind{Name: "profile", profile: true}
)

func (k Kind) dir(resultsDir, id string) string {
	return filepath.Join(resultsDir, k.Name+"s", id)
}

func (k Kind) artifactPath(resultsDir, id string) string {
	return filepath.Join(k.dir(resultsDir, id), "result."+k.Name+".json")
}

// pprofPath is in the directory that benchmarkoor gives the results of the test.
func (k Kind) pprofPath(resultsDir, id, test string) string {
	return filepath.Join(k.dir(resultsDir, id), sanitizeResultPath(test), "profile.pb.gz")
}

// artifact never holds extra_args, since they carry rig addresses.
type artifact struct {
	Timestamp   int64                                `json:"timestamp"`
	SuiteHash   string                               `json:"suite_hash"`
	Instance    instance                             `json:"instance"`
	Metadata    config.MetadataConfig                `json:"metadata"`
	Zkvm        string                               `json:"zkvm"`
	Image       string                               `json:"image"`
	ImageSHA256 string                               `json:"image_sha256,omitempty"`
	Command     []string                             `json:"command,omitempty"`
	ELFURL      string                               `json:"elf_url"`
	ELFSHA256   string                               `json:"elf_sha256"`
	Tests       map[string]*ereserver.CostEstimation `json:"tests"`
	Failures    map[string]string                    `json:"failures,omitempty"`
}

type instance struct {
	ID     string `json:"id"`
	Client string `json:"client"`
}

type job struct {
	name  string
	stdin []byte
}

type outcome struct {
	name  string
	cost  *ereserver.CostEstimation
	guest *ereserver.GuestError
}

func (k Kind) Run(ctx context.Context, target, ereTag, elfURL string, concurrency int, output io.Writer) error {
	info, err := os.Stat(target)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		if elfURL != "" {
			return errors.New("--elf applies only to a run directory, since a configuration names the ELF of each instance")
		}
		return k.runInstances(ctx, target, ereTag, concurrency, output)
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
	path := k.artifactPath(resultsDir, id)
	result, err := readArtifact(path)
	if err != nil {
		return err
	}
	started, elf, err := k.newArtifact(ctx, run.Metadata.Labels, ereTag, cmp.Or(elfURL, run.ELFSource), run.dir)
	if err != nil {
		return err
	}
	if len(result.Tests)+len(result.Failures) > 0 && (result.Image != started.Image || result.ELFSHA256 != started.ELFSHA256) {
		return fmt.Errorf("%s holds records of image %s and elf %s, not of image %s and elf %s, so remove it to %s again",
			path, result.Image, result.ELFSHA256, started.Image, started.ELFSHA256, k.Name)
	}
	started.Timestamp, started.SuiteHash, started.Instance, started.Metadata = run.Timestamp, run.SuiteHash, run.Instance.instance, run.Metadata
	started.Command = append(started.Command, "--elf", started.ELFURL)
	started.ImageSHA256, started.Tests, started.Failures = result.ImageSHA256, result.Tests, result.Failures
	p := &progress{Kind: k, resultsDir: resultsDir, id: id, result: started, out: deploy.NewOutput(output)}
	return p.complete(ctx, names, elf, func() (string, error) {
		return prepareFixtures(ctx, resultsDir, run.SuiteHash)
	}, concurrency)
}

func (k Kind) runInstances(ctx context.Context, path, ereTag string, concurrency int, output io.Writer) error {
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
		source, err := elfSource(clientInstance.ExtraArgs)
		if err == nil {
			started[i], elfs[i], err = k.newArtifact(ctx, cfg.GetMetadataLabels(clientInstance), ereTag, source, path)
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
		id, result, err := k.continuation(resultsDir, s)
		if err != nil {
			return err
		}
		if result == nil {
			var random [4]byte
			_, _ = rand.Read(random[:])
			s.Timestamp = time.Now().Unix()
			id, result = fmt.Sprintf("%d_%s_%s", s.Timestamp, hex.EncodeToString(random[:]), s.Instance.ID), s
		}
		fmt.Fprintf(output, "%s: %s\n", k.Name, id)
		result.Command = s.Command
		p := &progress{Kind: k, resultsDir: resultsDir, id: id, result: result, out: deploy.NewOutput(output)}
		if err := p.complete(ctx, suite.names, elfs[i], func() (string, error) { return suite.fixtures, nil }, concurrency); err != nil {
			return err
		}
	}
	return nil
}

func (k Kind) newArtifact(ctx context.Context, labels map[string]string, ereTag, source, target string) (*artifact, []byte, error) {
	zkvm := labels["zkvm"]
	if zkvm == "" {
		return nil, nil, errors.New("metadata.labels holds no zkvm label")
	}
	tag := ereTag
	if tag == "" {
		var err error
		if tag, err = ereserver.Tag(zkvm, labels["zkvm_version"], k.profile); err != nil {
			return nil, nil, fmt.Errorf("%w, so pass --ere-tag to select one", err)
		}
	}
	elf, elfSHA256, err := resolveELF(ctx, source)
	if err != nil {
		return nil, nil, err
	}
	return &artifact{
		Metadata:  config.MetadataConfig{Labels: labels},
		Zkvm:      zkvm,
		Image:     ereserver.Image(zkvm, tag),
		Command:   []string{"provoor", k.Name, filepath.Clean(relativeToWorkingDir(target)), "--ere-tag", tag},
		ELFURL:    relativeToWorkingDir(source),
		ELFSHA256: elfSHA256,
		Tests:     map[string]*ereserver.CostEstimation{},
		Failures:  map[string]string{},
	}, elf, nil
}

func resolveELF(ctx context.Context, source string) (elf []byte, elfSHA256 string, err error) {
	elf, err = deploy.ResolveSource(ctx, source)
	if err != nil {
		return nil, "", err
	}
	digest := sha256.Sum256(elf)
	return elf, hex.EncodeToString(digest[:]), nil
}

// The published artifact holds no home path.
func relativeToWorkingDir(path string) string {
	if workingDir, err := os.Getwd(); err == nil && filepath.IsAbs(path) {
		if relative, err := filepath.Rel(workingDir, path); err == nil {
			return relative
		}
	}
	return path
}

func (k Kind) continuation(resultsDir string, started *artifact) (string, *artifact, error) {
	var id string
	var latest *artifact
	err := k.scan(resultsDir, func(otherID string, other *artifact) {
		if other.Instance.ID == started.Instance.ID && sameEstimation(other, started) &&
			(latest == nil || other.Timestamp > latest.Timestamp) {
			id, latest = otherID, other
		}
	})
	return id, latest, err
}

// The mirror is the estimate that a profile also writes at its id.
type progress struct {
	Kind
	resultsDir, id string
	result, mirror *artifact
	out            *deploy.Output
}

// prepare returns the fixtures directory and runs only when a test is pending.
func (p *progress) complete(ctx context.Context, names []string, elf []byte, prepare func() (string, error), concurrency int) error {
	if p.profile {
		for _, name := range names {
			if !filepath.IsLocal(sanitizeResultPath(name)) {
				return fmt.Errorf("test name %q is not a local path", name)
			}
		}
	}
	var err error
	if p.mirror, err = p.readMirror(); err != nil {
		return err
	}
	sources, err := p.reuse(names)
	if err != nil {
		return err
	}
	pending := pendingTests(names, p.result)
	if len(pending) == 0 {
		if err := p.linkPprofs(sources); err != nil {
			return err
		}
		if err := p.save(); err != nil {
			return err
		}
		p.out.Printf("%s: nothing to do", p.Name)
		return nil
	}

	fixtures, err := prepare()
	if err != nil {
		return err
	}
	host, err := dial(ctx, "")
	if err != nil {
		return err
	}
	defer func() { _ = host.Close() }()
	p.out.Printf("[local] starting %s", p.result.Image)
	server, err := ereserver.Start(ctx, host, p.result.Image, elf, p.out)
	if err != nil {
		return err
	}
	defer func() {
		if err := server.Close(); err != nil {
			p.out.Printf("removing %s: %v", server.Name, err)
		}
	}()
	p.result.ImageSHA256 = server.ImageSHA256
	if err := p.linkPprofs(sources); err != nil {
		return err
	}
	p.out.Printf("measuring %d tests with %s", len(pending), p.result.Image)
	return p.measureAll(ctx, &server.Client, fixtures, pending, concurrency)
}

func (p *progress) measureAll(ctx context.Context, client *ereserver.Client, fixtures string, pending map[string]struct{}, concurrency int) error {
	jobs, outcomes := make(chan job), make(chan outcome)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		defer close(jobs)
		return walkFixtures(ctx, fixtures, pending, jobs)
	})
	for range concurrency {
		group.Go(func() error {
			for input := range jobs {
				cost, err := p.measure(ctx, client, input)
				var guest *ereserver.GuestError
				if err != nil && !errors.As(err, &guest) {
					return fmt.Errorf("%s %s: %w", p.Name, input.name, err)
				}
				outcomes <- outcome{name: input.name, cost: cost, guest: guest}
			}
			return nil
		})
	}
	var err error
	go func() {
		err = group.Wait()
		close(outcomes)
	}()

	// The loop drains every outcome, so a worker never blocks on its send.
	measured, failed := 0, 0
	var saveErr error
	for done := range outcomes {
		measured++
		if done.guest != nil {
			failed++
			p.result.Failures[done.name] = done.guest.Message
		} else {
			p.result.Tests[done.name] = done.cost
		}
		if saveErr != nil || measured%progressInterval != 0 {
			continue
		}
		p.out.Printf("measured %d/%d", measured, len(pending))
		if saveErr = p.save(); saveErr != nil {
			cancel()
		}
	}
	if saveErr != nil {
		return saveErr
	}
	// An estimate without any record saves nothing.
	if len(p.result.Tests)+len(p.result.Failures) == 0 {
		return err
	}
	if err := errors.Join(err, p.save()); err != nil {
		return err
	}
	p.out.Printf("measured %d tests, %d failed", measured, failed)
	return nil
}

// A profile writes the pprof file before the record that names it.
func (p *progress) measure(ctx context.Context, client *ereserver.Client, input job) (*ereserver.CostEstimation, error) {
	if !p.profile {
		return client.ExecuteEstimatedCost(ctx, input.stdin)
	}
	profiled, err := client.Profile(ctx, input.stdin)
	if err != nil {
		return nil, err
	}
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, _ = writer.Write(profiled.Pprof)
	_ = writer.Close()
	if err := writeFile(p.pprofPath(p.resultsDir, p.id, input.name), compressed.Bytes()); err != nil {
		return nil, err
	}
	// A copy keeps the pprof profile out of the artifact memory.
	cost := profiled.CostEstimation
	return &cost, nil
}

// A recorded failure is a guest exit on the input of the test, so it is final.
func pendingTests(names []string, result *artifact) map[string]struct{} {
	pending := map[string]struct{}{}
	for _, name := range names {
		_, measured := result.Tests[name]
		_, failed := result.Failures[name]
		if !measured && !failed {
			pending[name] = struct{}{}
		}
	}
	return pending
}

func (p *progress) reuse(names []string) (map[string]string, error) {
	reused := 0
	sources := map[string]string{}
	err := p.scan(p.resultsDir, func(otherID string, other *artifact) {
		if otherID == p.id || !sameEstimation(other, p.result) {
			return
		}
		for name := range pendingTests(names, p.result) {
			if cost, ok := other.Tests[name]; ok {
				p.result.Tests[name], sources[name] = cost, otherID
				reused++
			} else if message, ok := other.Failures[name]; ok {
				p.result.Failures[name] = message
				reused++
			}
		}
	})
	if reused > 0 {
		p.out.Printf("%s: reused %d records of earlier %ss", p.Name, reused, p.Name)
	}
	return sources, err
}

// The pprof links land right before a save, so an earlier failure leaves none.
func (p *progress) linkPprofs(sources map[string]string) error {
	if !p.profile {
		return nil
	}
	for name, otherID := range sources {
		destination := p.pprofPath(p.resultsDir, p.id, name)
		if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
			return err
		}
		// An interrupted run can leave a pprof file without its record.
		if err := os.Remove(destination); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if err := os.Link(p.pprofPath(p.resultsDir, otherID, name), destination); err != nil {
			return err
		}
	}
	return nil
}

func (k Kind) scan(resultsDir string, visit func(id string, other *artifact)) error {
	entries, err := os.ReadDir(k.dir(resultsDir, ""))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		other, err := readArtifact(k.artifactPath(resultsDir, entry.Name()))
		if err != nil {
			return err
		}
		visit(entry.Name(), other)
	}
	return nil
}

func sameEstimation(a, b *artifact) bool {
	return a.Image == b.Image && a.ELFSHA256 == b.ELFSHA256 && a.SuiteHash == b.SuiteHash
}

// An estimate of another image, ELF, or suite at the id of a profile is no mirror.
func (p *progress) readMirror() (*artifact, error) {
	if !p.profile {
		return nil, nil
	}
	path := Estimate.artifactPath(p.resultsDir, p.id)
	mirror, err := readArtifact(path)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(path); err == nil && !sameEstimation(mirror, p.result) {
		p.out.Printf("%s: keeps %s, which holds another image, ELF, or suite", p.Name, filepath.Join("estimates", p.id))
		return nil, nil
	}
	return mirror, nil
}

// A missing file reads as an empty artifact.
func readArtifact(path string) (*artifact, error) {
	result := &artifact{Tests: map[string]*ereserver.CostEstimation{}, Failures: map[string]string{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, result); err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}
	return result, nil
}

func (p *progress) save() error {
	if err := writeArtifact(p.artifactPath(p.resultsDir, p.id), p.result); err != nil || p.mirror == nil {
		return err
	}
	merged := *p.result
	merged.Tests, merged.Failures = maps.Clone(p.mirror.Tests), maps.Clone(p.mirror.Failures)
	for name := range p.result.Tests {
		delete(merged.Failures, name)
	}
	for name := range p.result.Failures {
		delete(merged.Tests, name)
	}
	maps.Copy(merged.Tests, p.result.Tests)
	maps.Copy(merged.Failures, p.result.Failures)
	return writeArtifact(Estimate.artifactPath(p.resultsDir, p.id), &merged)
}

func writeArtifact(path string, result *artifact) error {
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	return writeFile(path, append(data, '\n'))
}

// The rename keeps the last complete file on an interrupted write.
func writeFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	_, err = temp.Write(data)
	// CreateTemp makes a private file, while the results are published.
	err = errors.Join(err, temp.Close(), os.Chmod(temp.Name(), 0o644))
	if err == nil {
		err = os.Rename(temp.Name(), path)
	}
	if err != nil {
		_ = os.Remove(temp.Name())
	}
	return err
}

func (k Kind) Link(ctx context.Context, runDir, estimateDir string, output io.Writer) error {
	run, err := readRunConfig(runDir)
	if err != nil {
		return err
	}
	if estimateDir, err = filepath.Abs(estimateDir); err != nil {
		return err
	}
	resultsDir, id, oldID := run.resultsDir(), run.id(), filepath.Base(estimateDir)
	path := k.artifactPath(resultsDir, oldID)
	if filepath.Dir(estimateDir) != k.dir(resultsDir, "") {
		return fmt.Errorf("%s is not in %s of the run", estimateDir, k.dir(resultsDir, ""))
	}
	if _, err := os.Stat(path); err != nil {
		return err
	}
	result, err := readArtifact(path)
	if err != nil {
		return err
	}
	if oldID == id {
		fmt.Fprintf(output, "%s: %s already links to the run\n", k.Name, id)
		return nil
	}
	if _, err := os.Stat(k.dir(resultsDir, id)); err == nil {
		return fmt.Errorf("%s exists already", k.dir(resultsDir, id))
	}
	if result.SuiteHash != run.SuiteHash {
		return fmt.Errorf("%s holds records of suite %s, not of suite %s of the run", estimateDir, result.SuiteHash, run.SuiteHash)
	}
	_, elfSHA256, err := resolveELF(ctx, run.ELFSource)
	if err != nil {
		return err
	}
	if result.ELFSHA256 != elfSHA256 {
		return fmt.Errorf("%s holds records of elf %s, not of elf %s of the run", estimateDir, result.ELFSHA256, elfSHA256)
	}
	if err := os.Rename(estimateDir, k.dir(resultsDir, id)); err != nil {
		return err
	}
	moved := true
	if k.profile {
		if moved, err = linkMirror(resultsDir, oldID, id, result, output); err != nil {
			return err
		}
	}
	// The rename changes a directory name that the estimate index holds.
	if _, err := os.Stat(filepath.Join(resultsDir, "estimates", "index.json")); err == nil && moved {
		index, err := executor.GenerateEstimateIndex(resultsDir)
		if err != nil {
			return err
		}
		if err := executor.WriteEstimateIndex(resultsDir, index, nil); err != nil {
			return err
		}
	}
	fmt.Fprintf(output, "%s: linked %s to run %s\n", k.Name, oldID, id)
	return nil
}

// An estimate at the id of the run stays.
func linkMirror(resultsDir, oldID, id string, profiled *artifact, output io.Writer) (bool, error) {
	// The empty ELF digest of a missing estimate matches no profile.
	mirror, err := readArtifact(Estimate.artifactPath(resultsDir, oldID))
	if err != nil || !sameEstimation(mirror, profiled) {
		return false, err
	}
	if _, err := os.Stat(Estimate.dir(resultsDir, id)); err == nil {
		fmt.Fprintf(output, "profile: keeps %s, since %s exists already\n", filepath.Join("estimates", oldID), filepath.Join("estimates", id))
		return false, nil
	}
	err = os.Rename(Estimate.dir(resultsDir, oldID), Estimate.dir(resultsDir, id))
	return err == nil, err
}

// MissingFiles counts tests with a cost but no pprof file, which a rerun does not measure again.
type runStatus struct {
	Supported    bool `json:"supported"`
	Tests        int  `json:"tests"`
	Failures     int  `json:"failures"`
	Pending      int  `json:"pending"`
	MissingFiles int  `json:"missing_files"`
}

func (k Kind) Status(runDir string, output io.Writer) error {
	run, err := readRunConfig(runDir)
	if err != nil {
		return err
	}
	names, err := readTestNames(run.dir)
	if err != nil {
		return err
	}
	resultsDir, id := run.resultsDir(), run.id()
	result, err := readArtifact(k.artifactPath(resultsDir, id))
	if err != nil {
		return err
	}
	_, err = ereserver.Tag(run.Metadata.Labels["zkvm"], run.Metadata.Labels["zkvm_version"], k.profile)
	status := runStatus{Supported: err == nil, Tests: len(names), Pending: len(pendingTests(names, result))}
	for _, name := range names {
		if _, failed := result.Failures[name]; failed {
			status.Failures++
		}
		if _, measured := result.Tests[name]; !measured || !k.profile {
			continue
		}
		if _, err := os.Stat(k.pprofPath(resultsDir, id, name)); errors.Is(err, fs.ErrNotExist) {
			status.MissingFiles++
		} else if err != nil {
			return err
		}
	}
	return json.NewEncoder(output).Encode(status)
}

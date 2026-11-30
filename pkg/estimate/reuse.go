package estimate

import (
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
)

// continuation returns the latest result of kind k with the instance, image, ELF, and suite of started, or a nil
// result when none exists.
func (k Kind) continuation(resultsDir string, started *artifact) (string, *artifact, error) {
	var (
		id     string
		latest *artifact
	)

	err := k.scan(resultsDir, func(otherID string, other *artifact) {
		if other.Instance.ID == started.Instance.ID && sameEstimation(other, started) &&
			(latest == nil || other.Timestamp > latest.Timestamp) {
			id, latest = otherID, other
		}
	})

	return id, latest, err
}

// reuse copies the records of pending tests from other results of the same estimation. It returns the id of the
// source of each reused cost, which a profile needs for the pprof file.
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
		p.logger.Info("reused records of earlier results", slog.Int("records", reused))
	}

	return sources, err
}

// linkPprofs hard links the pprof file of each reused cost. The links land right before a save, so an earlier
// failure leaves none.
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

// readMirror sets the mirror of a profile. An estimate of another image, ELF, or suite at the id of the profile is
// no mirror.
func (p *progress) readMirror() error {
	if !p.profile {
		return nil
	}

	path := Estimate.artifactPath(p.resultsDir, p.id)

	mirror, err := readArtifact(path)
	if err != nil {
		return err
	}

	if _, err = os.Stat(path); err == nil && !sameEstimation(mirror, p.result) {
		p.logger.Info("keeping an estimate of another image, ELF, or suite", slog.String("path", filepath.Join("estimates", p.id)))

		return nil
	}

	p.mirror = mirror

	return nil
}

// save writes the result and, for a profile, merges its records into the mirror.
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

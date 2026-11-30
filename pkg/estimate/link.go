package estimate

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/ethpandaops/benchmarkoor/pkg/executor"

	"github.com/han0110/provoor/pkg/deploy"
)

// Link renames the result directory resultDir to the id of the run in runDir, so the UI links them. The result
// must hold the suite and the ELF of the run. A profile also renames its estimate.
func (r *Runner) Link(ctx context.Context, runDir, resultDir string) error {
	run, err := readRunConfig(runDir)
	if err != nil {
		return err
	}

	if resultDir, err = filepath.Abs(resultDir); err != nil {
		return err
	}

	resultsDir, id, oldID := run.resultsDir(), run.id(), filepath.Base(resultDir)

	path := r.kind.artifactPath(resultsDir, oldID)
	if filepath.Dir(resultDir) != r.kind.dir(resultsDir, "") {
		return fmt.Errorf("%s is not in %s of the run", resultDir, r.kind.dir(resultsDir, ""))
	}

	if _, err = os.Stat(path); err != nil {
		return err
	}

	result, err := readArtifact(path)
	if err != nil {
		return err
	}

	if oldID == id {
		r.logger.Info("already linked to the run", slog.String("id", id))

		return nil
	}

	if _, err = os.Stat(r.kind.dir(resultsDir, id)); err == nil {
		return fmt.Errorf("%s exists already", r.kind.dir(resultsDir, id))
	}

	if result.SuiteHash != run.SuiteHash {
		return fmt.Errorf("%s holds records of suite %s, not of suite %s of the run", resultDir, result.SuiteHash, run.SuiteHash)
	}

	elf, err := deploy.ResolveSource(ctx, run.ELFSource)
	if err != nil {
		return err
	}

	if elfSHA256 := digestELF(elf); result.ELFSHA256 != elfSHA256 {
		return fmt.Errorf("%s holds records of elf %s, not of elf %s of the run", resultDir, result.ELFSHA256, elfSHA256)
	}

	err = os.Rename(resultDir, r.kind.dir(resultsDir, id))
	if err != nil {
		return err
	}

	moved := true
	if r.kind.profile {
		if moved, err = r.linkMirror(resultsDir, oldID, id, result); err != nil {
			return err
		}
	}
	// The rename changes a directory name that the estimate index holds.
	if _, err = os.Stat(filepath.Join(resultsDir, "estimates", "index.json")); err == nil && moved {
		index, indexErr := executor.GenerateEstimateIndex(resultsDir)
		if indexErr != nil {
			return indexErr
		}

		if err := executor.WriteEstimateIndex(resultsDir, index, nil); err != nil {
			return err
		}
	}

	r.logger.Info("linked", slog.String("from", oldID), slog.String("to", id))

	return nil
}

// linkMirror renames the estimate of a profile and reports whether it moved. An estimate at the id of the run
// stays.
func (r *Runner) linkMirror(resultsDir, oldID, id string, profiled *artifact) (bool, error) {
	// The empty ELF digest of a missing estimate matches no profile.
	mirror, err := readArtifact(Estimate.artifactPath(resultsDir, oldID))
	if err != nil || !sameEstimation(mirror, profiled) {
		return false, err
	}

	if _, err = os.Stat(Estimate.dir(resultsDir, id)); err == nil {
		r.logger.Info("keeping the estimate, since the run has one",
			slog.String("path", filepath.Join("estimates", oldID)), slog.String("existing", filepath.Join("estimates", id)))

		return false, nil
	}

	err = os.Rename(Estimate.dir(resultsDir, oldID), Estimate.dir(resultsDir, id))

	return err == nil, err
}

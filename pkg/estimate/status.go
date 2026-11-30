package estimate

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"

	"github.com/han0110/provoor/pkg/ereserver"
)

// runStatus is the JSON line of Status. provoor-runs/scripts/profile.sh reads its keys. MissingFiles counts tests
// with a cost but no pprof file, which a rerun does not measure again.
type runStatus struct {
	Supported    bool `json:"supported"`
	Tests        int  `json:"tests"`
	Failures     int  `json:"failures"`
	Pending      int  `json:"pending"`
	MissingFiles int  `json:"missing_files"`
}

// Status writes one JSON line to output with whether the zkvm labels of the run in runDir map to an image, and
// the test, failure, pending, and missing file counts of its result.
func (r *Runner) Status(runDir string, output io.Writer) error {
	run, err := readRunConfig(runDir)
	if err != nil {
		return err
	}

	names, err := readTestNames(run.dir)
	if err != nil {
		return err
	}

	resultsDir, id := run.resultsDir(), run.id()

	result, err := readArtifact(r.kind.artifactPath(resultsDir, id))
	if err != nil {
		return err
	}

	_, tagErr := ereserver.Tag(run.Metadata.Labels["zkvm"], run.Metadata.Labels["zkvm_version"], r.kind.profile)

	status := runStatus{Supported: tagErr == nil, Tests: len(names), Pending: len(pendingTests(names, result))}
	for _, name := range names {
		if _, failed := result.Failures[name]; failed {
			status.Failures++
		}

		if _, measured := result.Tests[name]; !measured || !r.kind.profile {
			continue
		}

		if _, err = os.Stat(r.kind.pprofPath(resultsDir, id, name)); errors.Is(err, fs.ErrNotExist) {
			status.MissingFiles++
		} else if err != nil {
			return err
		}
	}

	return json.NewEncoder(output).Encode(status)
}

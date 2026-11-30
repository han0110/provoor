// Package estimate measures the proving cost of each test of a benchmark run in an ere-server.
package estimate

import (
	"context"
	"log/slog"
	"path/filepath"

	"github.com/han0110/provoor/pkg/docker"
)

// Kind selects what a run measures and where it writes its results.
type Kind struct {
	// Name is the command name and the stem of the result directory and file.
	Name    string
	profile bool
}

var (
	// Estimate measures the cost of each test.
	Estimate = Kind{Name: "estimate"}
	// Profile measures the cost of each test with a pprof profile of the guest call stacks.
	Profile = Kind{Name: "profile", profile: true}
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

// Runner runs, links, and reports the results of one kind.
type Runner struct {
	kind   Kind
	logger *slog.Logger
	dial   func(ctx context.Context, ssh string) (*docker.Host, error)
}

// NewRunner returns a Runner of kind that starts its ere-server on the daemon that dial reaches.
func NewRunner(logger *slog.Logger, kind Kind, dial func(ctx context.Context, ssh string) (*docker.Host, error)) *Runner {
	return &Runner{
		kind:   kind,
		logger: logger.With(slog.String("component", kind.Name)),
		dial:   dial,
	}
}

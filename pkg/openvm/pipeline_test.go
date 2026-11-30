package openvm

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/han0110/provoor/pkg/deploy/deploytest"
)

// The input holds the two bodies the manager serves. The workers register out
// of order on two hosts. The first app segment of worker 0 has a dispatch
// stamp. The later segment #7 fast forwards from before the proof start, so
// its metering falls away, and segment #12 does not fast forward. The clock of
// worker 0 runs ahead of the manager clock for segment #30, so its negative
// network transport clamps to zero. The leaf reports a sub metric that has no
// label, and the internal proof compresses.
func TestPipelineGolden(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "pipeline.json"))
	if err != nil {
		t.Fatal(err)
	}

	var input struct {
		View    pipelineView `json:"proof_pipeline"`
		Workers workerList   `json:"workers"`
	}
	if err = json.Unmarshal(raw, &input); err != nil {
		t.Fatal(err)
	}

	pipeline, err := mapPipeline(&input.View, input.Workers.Workers)
	if err != nil {
		t.Fatal(err)
	}

	lines := make([]string, 0, len(pipeline.Breakdown)+len(pipeline.Tasks))
	for index, label := range pipeline.Breakdown {
		lines = append(lines, fmt.Sprintf("label %d %s", index, label))
	}

	for _, task := range pipeline.Tasks {
		kind, worker := pipeline.Kinds[task.Kind], pipeline.Workers[task.Worker]
		lines = append(lines, fmt.Sprintf("%s %s | %s %s | %s | %d+%d %v", worker.Node, worker.Name, kind.Row, task.ID, kind.Label, task.StartMs, task.DurationMs, task.Breakdown))
	}

	deploytest.Golden(t, filepath.Join("testdata", "pipeline.golden.json"), lines)
}

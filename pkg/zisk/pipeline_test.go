package zisk

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/han0110/provoor/pkg/deploy/deploytest"
	"github.com/han0110/provoor/pkg/zisk/api"
)

var proofStart = time.Date(2026, 9, 4, 10, 0, 0, 0, time.UTC)

func ms(offsetMs int64) uint64 { return uint64(proofStart.UnixMilli() + offsetMs) }

func record(proofType, id uint32, air string, startMs, endMs int64, spans ...*api.Span) *api.ProofTiming {
	return &api.ProofTiming{ProofType: proofType, Id: id, AirName: air, Start: ms(startMs), End: ms(endMs), Spans: spans}
}

func span(name uint32, startUs, endUs int64, depth uint32) *api.Span {
	return &api.Span{Name: name, StartUs: uint64(proofStart.UnixMicro() + startUs), EndUs: uint64(proofStart.UnixMicro() + endUs), Depth: depth}
}

// timeline renders one line for each breakdown label and for each task.
func timeline(t *testing.T, stats *api.ExecutionStats) []string {
	t.Helper()

	pipeline, err := mapPipeline(stats)
	if err != nil {
		t.Fatal(err)
	}

	lines := make([]string, 0, len(pipeline.Breakdown)+len(pipeline.Tasks))
	for index, label := range pipeline.Breakdown {
		lines = append(lines, fmt.Sprintf("label %d %s", index, label))
	}

	for _, task := range pipeline.Tasks {
		kind, worker := pipeline.Kinds[task.Kind], pipeline.Workers[task.Worker]
		segments, _ := json.Marshal(task.Segments)
		lines = append(lines, fmt.Sprintf("%s %s | %s %s | %s | %d+%d %s",
			worker.Node, worker.Name, kind.Row, task.ID, kind.Label, task.StartMs, task.DurationMs, segments))
	}

	return lines
}

// The job holds each record kind on two workers that arrive out of rank order.
// worker_10 runs a round trip whose clock runs 40 ms ahead and folds once.
// worker_2 folds in two tasks, runs a round trip without skew, and runs a task
// of one record without a dispatch stamp. A task of many records draws over the
// worker stamps even with a dispatch stamp. The basic proof has nested spans,
// one span that clips, and one that drops. The second job folds two airgroups
// and runs a round trip without spans.
// The worker ids follow deploy.WorkerNameFormat.
const (
	worker0 = "worker_0-gpu_0"
	worker2 = "worker_2-gpu_0"
)

func TestPipelineGolden(t *testing.T) {
	stats := &api.ExecutionStats{ProofStart: timestamppb.New(proofStart), Tasks: []*api.TaskTiming{
		{
			WorkerId: "worker_10-gpu_0", Phase: api.JobPhase_JOB_PHASE_CONTRIBUTIONS,
			CoordinatorStart: ms(0), WorkerStart: ms(60), WorkerEnd: ms(140), CoordinatorEnd: ms(100),
			ExecutorTime: &api.ExecutorTime{ExecutionDuration: 5}, Names: []string{"COMPUTE_MINIMAL_TRACE"},
			ProofTimings: []*api.ProofTiming{record(10, 0, "", 60, 140, span(0, 70000, 130000, 0))},
		},
		{
			WorkerId: worker2, Phase: api.JobPhase_JOB_PHASE_CONTRIBUTIONS,
			CoordinatorStart: ms(900), WorkerStart: ms(1000), WorkerEnd: ms(2200), CoordinatorEnd: ms(30000),
			ProofTimings: []*api.ProofTiming{
				record(10, 0, "", 1000, 1190), record(8, 137, "Main", 1120, 1900), record(11, 0, "", 1200, 1260),
				record(9, 137, "Main", 1905, 2100), record(12, 0, "", 2150, 2180),
			},
		},
		{
			WorkerId: worker2, Phase: api.JobPhase_JOB_PHASE_PROVE,
			Names: []string{"GEN_PROOF_137 [0:0]", "STARK_COMMIT_STAGE_1", "NTT", "DRAIN_QUEUE", "GEN_PROOF_138 [0:0]", "GEN_PROOFS", "CIRCOM_WITNESS_7"},
			ProofTimings: []*api.ProofTiming{
				record(13, 137, "Main", 3000, 6200),
				record(0, 137, "Main", 6300, 6310, span(0, 6300500, 6308000, 0), span(1, 6301000, 6304000, 1), span(2, 6301200, 6301350, 2),
					span(3, 6299000, 6300200, 0), span(3, 6311000, 6312000, 0)),
				record(14, 137, "Main", 6310, 7000), record(1, 137, "Main", 7000, 7400),
				record(16, 137, "Main", 7400, 7500, span(6, 7600000, 7700000, 0)), record(2, 137, "Main", 7500, 7800),
				record(15, 4, "", 7800, 7900), record(3, 4, "", 7900, 8200),
			},
		},
		{
			WorkerId: worker2, Phase: api.JobPhase_JOB_PHASE_RECURSE,
			ProofTimings: []*api.ProofTiming{record(15, 0, "", 8300, 8400), record(3, 0, "", 8400, 8600)},
		},
		{
			WorkerId: "worker_10-gpu_0", Phase: api.JobPhase_JOB_PHASE_RECURSE,
			ProofTimings: []*api.ProofTiming{record(15, 0, "", 8300, 8350), record(3, 0, "", 8350, 8700)},
		},
		{
			WorkerId: worker2, Phase: api.JobPhase_JOB_PHASE_RECURSE,
			CoordinatorStart: ms(9000), WorkerStart: ms(9003), WorkerEnd: ms(9015), CoordinatorEnd: ms(9020), Names: []string{"STARK_GPU_PROOF"},
			ProofTimings: []*api.ProofTiming{record(4, 0, "", 9005, 9014, span(0, 9006000, 9013000, 0))},
		},
		{
			WorkerId: worker2, Phase: api.JobPhase_JOB_PHASE_RECURSE,
			WorkerStart: ms(9100), WorkerEnd: ms(9200), CoordinatorEnd: ms(9300), Names: []string{"STARK_GPU_PROOF"},
			ProofTimings: []*api.ProofTiming{record(5, 0, "", 9100, 9200, span(0, 9100000, 9200000, 0))},
		},
	}}
	airgroups := &api.ExecutionStats{ProofStart: timestamppb.New(proofStart), Tasks: []*api.TaskTiming{{
		WorkerId: worker0, Phase: api.JobPhase_JOB_PHASE_CONTRIBUTIONS, CoordinatorStart: ms(0), WorkerStart: ms(10), WorkerEnd: ms(40), CoordinatorEnd: ms(45),
		ProofTimings: []*api.ProofTiming{record(10, 0, "", 10, 40)},
	}, {
		WorkerId: worker0, Phase: api.JobPhase_JOB_PHASE_RECURSE,
		ProofTimings: []*api.ProofTiming{record(15, 4, "", 50, 100), record(3, 4, "", 100, 300), {ProofType: 3, Id: 4, AirgroupId: 1, Start: ms(300), End: ms(500)}},
	}}}

	deploytest.Golden(t, filepath.Join("testdata", "pipeline.golden.json"), map[string][]string{"job": timeline(t, stats), "airgroups": timeline(t, airgroups)})
}

// The kinds of one legend entry share its shade, so they share a phase.
func TestPipelineKindsOfOneLegendEntryShareAPhase(t *testing.T) {
	phases := make(map[string]string)
	for _, kind := range pipelineKinds {
		if phase, seen := phases[kind.Legend]; seen && phase != kind.Phase {
			t.Errorf("legend %q draws in phases %s and %s", kind.Legend, phase, kind.Phase)
		}

		phases[kind.Legend] = kind.Phase
	}
}

// An unmapped record kind, phase, or span name fails. Stats without a proof start, a task, or a record
// report no timeline.
func TestPipelineRejects(t *testing.T) {
	task := func(phase api.JobPhase, records ...*api.ProofTiming) *api.ExecutionStats {
		return &api.ExecutionStats{ProofStart: timestamppb.New(proofStart), Tasks: []*api.TaskTiming{{
			WorkerId: worker0, Phase: phase, Names: []string{"STARK_PROOF"}, ProofTimings: records,
		}}}
	}

	prove := api.JobPhase_JOB_PHASE_PROVE
	for name, tc := range map[string]struct {
		stats   *api.ExecutionStats
		wantErr bool
	}{
		"proof type 6":         {task(prove, record(6, 0, "", 0, 10)), true},
		"proof type past kind": {task(prove, record(uint32(len(proofTypeKinds)), 0, "", 0, 10)), true},
		"unmapped phase":       {task(api.JobPhase_JOB_PHASE_UNSPECIFIED), true},
		"unknown span name":    {task(prove, record(0, 137, "Main", 100, 500, span(1, 100000, 200000, 0))), true},
		"no proof start":       {&api.ExecutionStats{}, false},
		"no task":              {&api.ExecutionStats{ProofStart: timestamppb.New(proofStart)}, false},
		"no record":            {task(prove), false},
	} {
		pipeline, err := mapPipeline(tc.stats)
		if pipeline != nil || (err != nil) != tc.wantErr {
			t.Errorf("%s: pipeline = %+v, %v, want no timeline and an error %t", name, pipeline, err, tc.wantErr)
		}
	}
}

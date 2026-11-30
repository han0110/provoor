package openvm

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"slices"
	"time"

	"github.com/han0110/provoor/pkg/prove"
)

const (
	kindExecution = iota
	kindFastForward
	kindSegment
	kindLeaf
	kindInternal
	kindWrap
)

// Several kinds share these texts as a label, a legend entry, or a row group.
const (
	labelSegment             = "Segment"
	labelLeafAggregation     = "Leaf Aggregation"
	labelInternalAggregation = "Internal Aggregation"
)

var pipelineKinds = []prove.TaskKind{
	{Name: "execution", Label: "Metered Execution", Legend: "Metered Execution", Row: labelSegment, Phase: prove.PhaseExecution},
	{Name: "fastfwd", Label: "Fast Forward", Legend: "Fast Forward", Row: labelSegment, Phase: prove.PhaseExecution},
	{Name: "segment", Label: labelSegment, Legend: labelSegment, Row: labelSegment, Phase: prove.PhaseBase},
	{Name: "leaf", Label: labelLeafAggregation, Legend: labelLeafAggregation, Row: labelLeafAggregation, Phase: prove.PhaseRecursion},
	{Name: "internal", Label: labelInternalAggregation, Legend: labelInternalAggregation, Row: labelInternalAggregation, Phase: prove.PhaseRecursion},
	{Name: "wrap", Label: "Wrap", Legend: "Wrap", Row: labelInternalAggregation, Phase: prove.PhaseWrap},
}

var pipelineBreakdown = []struct{ label, subMetric string }{
	{"Execute Preflight", "execute_preflight_time_ms"},
	{"Postflight", "postflight_time_ms"},
	{"Trace Gen", "trace_gen_time_ms"},
	{"Main Trace Commit", "prover.main_trace_commit_time_ms"},
	{"LogUp GKR", "prover.rap_constraints.logup_gkr_time_ms"},
	{"Sumcheck Round 0", "prover.rap_constraints.round0_time_ms"},
	{"Sumcheck MLE Rounds", "prover.rap_constraints.mle_rounds_time_ms"},
	{"Openings", "prover.openings_time_ms"},
}

var breakdownLabels = func() []string {
	labels := make([]string, len(pipelineBreakdown), len(pipelineBreakdown)+1)
	for index, entry := range pipelineBreakdown {
		labels[index] = entry.label
	}

	return append(labels, prove.NetworkTransportLabel)
}()

type pipelineView struct {
	ProofStartTime time.Time    `json:"proof_start_time"`
	AppProofs      []taskTiming `json:"app_proofs"`
	LeafProofs     []taskTiming `json:"leaf_proofs"`
	InternalProofs []taskTiming `json:"internal_proofs"`
}

// Only the first app segment of a worker carries a dispatch stamp.
// A later segment stamps the start of its proving as its receipt.
type taskTiming struct {
	WorkerID          int                `json:"worker_id"`
	DispatchedAtMs    int64              `json:"dispatched_at_ms"`
	WorkerStartMs     int64              `json:"worker_start_ms"`
	WorkerEndMs       int64              `json:"worker_end_ms"`
	CompletedAtMs     int64              `json:"completed_at_ms"`
	SegmentStart      int                `json:"segment_start"`
	SegmentEnd        int                `json:"segment_end"`
	LayerIndex        int                `json:"layer_idx"`
	QueueWaitMs       int64              `json:"queue_wait_ms"`
	MeteredTimeMs     int64              `json:"metered_time_ms"`
	ProveTimeMs       int64              `json:"prove_time_ms"`
	FastForwardTimeMs int64              `json:"fastfwd_time_ms"`
	StarkProveTimeMs  int64              `json:"stark_prove_time_ms"`
	CompressionTimeMs int64              `json:"compression_time_ms"`
	SubMetrics        map[string]float64 `json:"sub_metrics"`
	WrapSubMetrics    map[string]float64 `json:"wrap_sub_metrics"`
}

type workerList struct {
	Workers []workerRegistration `json:"workers"`
}

// A worker list entry is a pair of the worker id and its registration.
type workerRegistration struct {
	WorkerID  int
	WorkerURL string
}

func (w *workerRegistration) UnmarshalJSON(data []byte) error {
	var pair [2]json.RawMessage
	if err := json.Unmarshal(data, &pair); err != nil {
		return err
	}

	var registered struct {
		WorkerURL string `json:"worker_url"`
	}
	if err := json.Unmarshal(pair[1], &registered); err != nil {
		return err
	}

	w.WorkerURL = registered.WorkerURL

	return json.Unmarshal(pair[0], &w.WorkerID)
}

// The first app segment has no start stamp, so it lasts the stark proving time plus the transport.
func mapPipeline(view *pipelineView, registrations []workerRegistration) (*prove.Pipeline, error) {
	builder := prove.NewPipelineBuilder(mapRegistrations(registrations))
	proofStartMs := view.ProofStartTime.UnixMilli()
	place := func(kind int, timing *taskTiming, id string, endMs, durationMs int64, breakdown [][2]int64) int64 {
		return builder.Place(kind, timing.WorkerID, id, endMs, durationMs, breakdown, nil)
	}

	for index := range view.AppProofs {
		timing := &view.AppProofs[index]
		id := fmt.Sprintf("#%d", timing.SegmentStart)
		endMs := timing.CompletedAtMs - proofStartMs
		transportMs := networkTransportMs(timing)

		durationMs := timing.StarkProveTimeMs + transportMs
		if timing.DispatchedAtMs == 0 {
			durationMs = timing.CompletedAtMs - timing.WorkerStartMs - timing.FastForwardTimeMs
		}

		segmentStartMs := place(kindSegment, timing, id, endMs, durationMs, withTransport(mapBreakdown(timing.SubMetrics), transportMs))
		fastForwardStartMs := place(kindFastForward, timing, id, segmentStartMs, timing.FastForwardTimeMs, nil)
		place(kindExecution, timing, id, fastForwardStartMs-timing.QueueWaitMs, timing.MeteredTimeMs, nil)
	}

	for index := range view.LeafProofs {
		timing := &view.LeafProofs[index]
		breakdown := withTransport(mapBreakdown(timing.SubMetrics), networkTransportMs(timing))
		place(kindLeaf, timing, segmentRange(timing), timing.CompletedAtMs-proofStartMs, timing.CompletedAtMs-timing.DispatchedAtMs, breakdown)
	}

	for index := range view.InternalProofs {
		timing := &view.InternalProofs[index]
		id := fmt.Sprintf("L%d %s", timing.LayerIndex, segmentRange(timing))
		endMs := timing.CompletedAtMs - proofStartMs
		breakdown := withTransport(mapBreakdown(timing.SubMetrics), networkTransportMs(timing))
		wrapStartMs := endMs - timing.CompressionTimeMs
		place(kindInternal, timing, id, wrapStartMs, wrapStartMs-(timing.DispatchedAtMs-proofStartMs), breakdown)
		place(kindWrap, timing, id, endMs, timing.CompressionTimeMs, mapBreakdown(timing.WrapSubMetrics))
	}

	return builder.Pipeline(pipelineKinds, breakdownLabels)
}

// A task without a dispatch stamp has only the reply leg.
func networkTransportMs(timing *taskTiming) int64 {
	dispatchedAtMs := cmp.Or(timing.DispatchedAtMs, timing.WorkerStartMs)

	return prove.NetworkTransportMs(dispatchedAtMs, timing.WorkerStartMs, timing.WorkerEndMs, timing.CompletedAtMs)
}

func withTransport(breakdown [][2]int64, transportMs int64) [][2]int64 {
	if transportMs == 0 {
		return breakdown
	}

	return append(breakdown, [2]int64{int64(len(pipelineBreakdown)), transportMs})
}

func mapRegistrations(registrations []workerRegistration) []prove.Registration[int] {
	byWorkerID := slices.SortedFunc(slices.Values(registrations), func(a, b workerRegistration) int {
		return cmp.Compare(a.WorkerID, b.WorkerID)
	})

	mapped := make([]prove.Registration[int], len(byWorkerID))
	for index, registration := range byWorkerID {
		mapped[index] = prove.Registration[int]{
			Key:  registration.WorkerID,
			Name: fmt.Sprintf("worker_%d", registration.WorkerID),
			Host: workerHost(registration.WorkerURL),
		}
	}

	return mapped
}

func workerHost(workerURL string) string {
	parsed, err := url.Parse(workerURL)
	if err != nil {
		return workerURL
	}

	return parsed.Hostname()
}

func segmentRange(timing *taskTiming) string {
	return fmt.Sprintf("%d-%d", timing.SegmentStart, timing.SegmentEnd)
}

func mapBreakdown(subMetrics map[string]float64) [][2]int64 {
	var breakdown [][2]int64

	for index, entry := range pipelineBreakdown {
		if value, reported := subMetrics[entry.subMetric]; reported {
			breakdown = append(breakdown, [2]int64{int64(index), int64(math.Round(value))})
		}
	}

	return breakdown
}

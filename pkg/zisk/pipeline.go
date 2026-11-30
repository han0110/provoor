package zisk

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/prove"
	"github.com/han0110/provoor/pkg/zisk/api"
)

const (
	kindExecute = iota
	kindPrecalc
	kindWitness
	kindRecompute
	kindRecursionWitness
	kindAggregationWitness
	kindChallenge
	kindCommit
	kindBasic
	kindCompressor
	kindRecursive1
	kindRecursive2
	kindVadcopFinal
	kindCompressed
	kindCompressorWitness
)

const kindUnmapped = -1

// Several kinds share these texts as a label, a legend entry, or a row group.
const (
	labelExecute           = "Execute"
	labelWitnessGeneration = "Witness Generation"
	labelContribution      = "Contribution"
	labelProof             = "Proof"
)

var pipelineKinds = []prove.TaskKind{
	{Name: "execute", Label: labelExecute, Legend: labelExecute, Row: labelExecute, Phase: prove.PhaseExecution},
	{Name: "precalc", Label: "Pre Calculate Witness Generation", Legend: labelWitnessGeneration, Row: "Pre Calculate Witness Generation", Phase: prove.PhaseWitness},
	{Name: "witness", Label: labelWitnessGeneration, Legend: labelWitnessGeneration, Row: labelContribution, Phase: prove.PhaseWitness},
	{Name: "recompute", Label: "Witness Recompute", Legend: labelWitnessGeneration, Row: labelProof, Phase: prove.PhaseWitness},
	{Name: "recursionwitness", Label: "Recursion Witness Generation", Legend: labelWitnessGeneration, Row: labelProof, Phase: prove.PhaseWitness},
	{Name: "aggregationwitness", Label: "Aggregation Witness Generation", Legend: labelWitnessGeneration, Row: "Fold", Phase: prove.PhaseWitness},
	{Name: "challenge", Label: "Calculate Internal Contributions", Legend: labelContribution, Row: "Calculate Internal Contributions", Phase: prove.PhaseBase},
	{Name: "commit", Label: labelContribution, Legend: labelContribution, Row: labelContribution, Phase: prove.PhaseBase},
	{Name: "basic", Label: "Basic Proof", Legend: "Basic Proof", Row: labelProof, Phase: prove.PhaseBase},
	{Name: "compressor", Label: "Compressor Proof", Legend: "Compressor Proof", Row: labelProof, Phase: prove.PhaseRecursion},
	{Name: "recursive1", Label: "Recursive1 Proof", Legend: "Recursive1 Proof", Row: labelProof, Phase: prove.PhaseRecursion},
	{Name: "recursive2", Label: "Recursive2 Proof", Legend: "Recursive2 Proof", Row: "Fold", Phase: prove.PhaseRecursion},
	{Name: "vadcopfinal", Label: "Vadcop Final Proof", Legend: "Wrap", Row: "Vadcop Final Proof", Phase: prove.PhaseWrap},
	{Name: "compressed", Label: "Vadcop Final Compressed Proof", Legend: "Wrap", Row: "Vadcop Final Compressed Proof", Phase: prove.PhaseWrap},
	{Name: "compressorwitness", Label: "Compressor Witness Generation", Legend: labelWitnessGeneration, Row: labelProof, Phase: prove.PhaseWitness},
}

// The first eight record kinds of proofman are the ProofType variants.
var proofTypeKinds = []int{
	kindBasic, kindCompressor, kindRecursive1, kindRecursive2, kindVadcopFinal, kindCompressed,
	kindUnmapped, kindUnmapped,
	kindWitness, kindCommit, kindExecute, kindPrecalc, kindChallenge, kindRecompute, kindRecursionWitness, kindAggregationWitness,
	kindCompressorWitness,
}

const unattributedLabel = "Unattributed"

// These upstream timers format ids after their name and an underscore.
var formattedTimerNames = []string{
	"CIRCOM_WITNESS", "COMPUTING_WC", "GENERATING_WC", "GEN_PROOF", "GEN_RECURSIVE_PROOF", "GET_CONTRIBUTION_AIR", "POOL_WAIT_WITNESS", "PREPARING_WC", "STAGING_WC",
}

func mapPipeline(stats *api.ExecutionStats) (*prove.Pipeline, error) {
	if stats.GetProofStart() == nil || len(stats.GetTasks()) == 0 {
		return nil, nil //nolint:nilnil // a job without timings has no pipeline, and the block line omits it
	}

	builder := prove.NewPipelineBuilder(mapRegistrations(stats.GetTasks()))
	proofStartMs := stats.GetProofStart().AsTime().UnixMilli()
	withAirgroup := foldsManyAirgroups(stats.GetTasks())
	rounds := foldRounds(stats.GetTasks())

	labelIndex := spanLabels(stats.GetTasks())

	labels := make([]string, len(labelIndex))
	for label, index := range labelIndex {
		labels[index] = label
	}

	for _, task := range stats.GetTasks() {
		switch task.GetPhase() {
		case api.JobPhase_JOB_PHASE_CONTRIBUTIONS, api.JobPhase_JOB_PHASE_PROVE, api.JobPhase_JOB_PHASE_RECURSE:
		default:
			return nil, fmt.Errorf("task of phase %s, which the timeline does not map", task.GetPhase())
		}

		if err := placeProofs(builder, task, proofStartMs, withAirgroup, rounds[task], labelIndex); err != nil {
			return nil, err
		}
	}

	pipeline, err := builder.Pipeline(pipelineKinds, labels)
	if err != nil || len(pipeline.Tasks) == 0 {
		return nil, err
	}

	return pipeline, nil
}

// A task of one record and a dispatch stamp spans the round trip on the coordinator clock.
// Its dispatch leg follows both clocks up to the transport, and its spans move by the same skew.
func placeProofs(builder *prove.PipelineBuilder[string], task *api.TaskTiming, proofStartMs int64, withAirgroup bool, round int, labelIndex map[string]int64) error {
	roundTrip := len(task.GetProofTimings()) == 1 && task.GetCoordinatorStart() != 0
	for _, proof := range task.GetProofTimings() {
		kind, err := proofKind(proof.GetProofType())
		if err != nil {
			return err
		}

		startMs, endMs := signed(proof.GetStart()), signed(proof.GetEnd())
		transportMs, dispatchMs, skewMs := int64(0), int64(0), int64(0)

		if roundTrip {
			startMs, endMs = signed(task.GetCoordinatorStart()), signed(task.GetCoordinatorEnd())
			workerStartMs := signed(task.GetWorkerStart())
			transportMs = prove.NetworkTransportMs(startMs, workerStartMs, signed(task.GetWorkerEnd()), endMs)
			dispatchMs = min(max(workerStartMs-startMs, 0), transportMs)
			skewMs = workerStartMs - startMs - dispatchMs
		}

		var segments [][4]int64

		if len(proof.GetSpans()) > 0 {
			fromUs, toUs := max(startMs-proofStartMs, 0)*1000, (endMs-proofStartMs)*1000

			workFromUs, workToUs := fromUs+dispatchMs*1000, toUs-(transportMs-dispatchMs)*1000
			if segments, err = mapSpans(proof.GetSpans(), task.GetNames(), labelIndex, (proofStartMs+skewMs)*1000, workFromUs, workToUs); err != nil {
				return err
			}

			segments = append(segments, unattributedSegments(segments, labelIndex[unattributedLabel], workFromUs, workToUs)...)
			transport := labelIndex[prove.NetworkTransportLabel]

			for _, leg := range [][2]int64{{fromUs, workFromUs}, {workToUs, toUs}} {
				if leg[0] < leg[1] {
					segments = append(segments, [4]int64{transport, leg[0], leg[1] - leg[0], 0})
				}
			}
		}

		id := proofID(kind, proof, withAirgroup, round)
		builder.Place(kind, task.GetWorkerId(), id, endMs-proofStartMs, endMs-startMs, nil, segments)
	}

	return nil
}

// spanLabels numbers each span label in the order of first sight, after the two fixed labels.
func spanLabels(tasks []*api.TaskTiming) map[string]int64 {
	labelIndex := map[string]int64{unattributedLabel: 0, prove.NetworkTransportLabel: 1}

	for _, task := range tasks {
		for _, name := range task.GetNames() {
			label := spanLabel(name)
			if _, seen := labelIndex[label]; !seen {
				labelIndex[label] = int64(len(labelIndex))
			}
		}
	}

	return labelIndex
}

func spanLabel(name string) string {
	for _, timer := range formattedTimerNames {
		if strings.HasPrefix(name, timer+"_") {
			return timer
		}
	}

	return name
}

func mapSpans(spans []*api.Span, names []string, labelIndex map[string]int64, proofStartUs, fromUs, toUs int64) ([][4]int64, error) {
	segments := [][4]int64{}

	for _, span := range spans {
		if int(span.GetName()) >= len(names) {
			return nil, fmt.Errorf("span of name %d, which a table of %d names does not hold", span.GetName(), len(names))
		}

		startUs := max(signed(span.GetStartUs())-proofStartUs, fromUs)

		endUs := min(signed(span.GetEndUs())-proofStartUs, toUs)
		if startUs < endUs {
			segments = append(segments, [4]int64{labelIndex[spanLabel(names[span.GetName()])], startUs, endUs - startUs, int64(span.GetDepth())})
		}
	}

	return segments, nil
}

func unattributedSegments(segments [][4]int64, label, fromUs, toUs int64) [][4]int64 {
	byStart := slices.SortedFunc(slices.Values(segments), func(a, b [4]int64) int { return cmp.Compare(a[1], b[1]) })

	var gaps [][4]int64

	coveredUs := fromUs
	for _, segment := range append(byStart, [4]int64{label, toUs, 0, 0}) {
		if segment[1] > coveredUs {
			gaps = append(gaps, [4]int64{label, coveredUs, segment[1] - coveredUs, 0})
		}

		coveredUs = max(coveredUs, segment[1]+segment[2])
	}

	return gaps
}

// A fold index is unique inside one worker, so the airgroup matters only when a second one folds.
func foldsManyAirgroups(tasks []*api.TaskTiming) bool {
	recursive2Type := proofType(kindRecursive2)
	airgroups := make(map[uint32]struct{}, 1)

	for _, task := range tasks {
		for _, proof := range task.GetProofTimings() {
			if proof.GetProofType() == recursive2Type {
				airgroups[proof.GetAirgroupId()] = struct{}{}
			}
		}
	}

	return len(airgroups) > 1
}

// Fold ids restart on each aggregation round of a worker, so the round tells two equal ids apart.
func foldRounds(tasks []*api.TaskTiming) map[*api.TaskTiming]int {
	foldTypes := []uint32{proofType(kindAggregationWitness), proofType(kindRecursive2)}
	byWorker := make(map[string][]*api.TaskTiming)

	for _, task := range tasks {
		if slices.ContainsFunc(task.GetProofTimings(), func(proof *api.ProofTiming) bool { return slices.Contains(foldTypes, proof.GetProofType()) }) {
			byWorker[task.GetWorkerId()] = append(byWorker[task.GetWorkerId()], task)
		}
	}

	rounds := make(map[*api.TaskTiming]int)

	for _, folding := range byWorker {
		if len(folding) > 1 {
			for index, task := range folding {
				rounds[task] = index + 1
			}
		}
	}

	return rounds
}

func proofType(kind int) uint32 {
	return uint32(slices.Index(proofTypeKinds, kind)) //nolint:gosec // the index into a table of 17 kinds fits
}

// signed converts a coordinator stamp in milliseconds or microseconds since 1970.
func signed(stamp uint64) int64 {
	return int64(stamp) //nolint:gosec // a stamp since 1970 stays far below 2^63
}

// An unmapped kind fails instead of drawing on the row of another kind.
func proofKind(proofType uint32) (int, error) {
	if int(proofType) >= len(proofTypeKinds) || proofTypeKinds[proofType] == kindUnmapped {
		return 0, fmt.Errorf("proof of type %d, which the timeline does not map", proofType)
	}

	return proofTypeKinds[proofType], nil
}

// The records of one instance share an id, which the frontend folds onto one row per row group.
func proofID(kind int, proof *api.ProofTiming, withAirgroup bool, round int) string {
	switch kind {
	case kindWitness, kindCommit, kindRecompute, kindRecursionWitness, kindCompressorWitness, kindBasic, kindCompressor, kindRecursive1:
		return fmt.Sprintf("%s #%d", proof.GetAirName(), proof.GetId())
	case kindAggregationWitness, kindRecursive2:
		id := fmt.Sprintf("#%d", proof.GetId())
		if withAirgroup {
			id = fmt.Sprintf("airgroup %d %s", proof.GetAirgroupId(), id)
		}

		if round > 0 {
			id = fmt.Sprintf("round %d %s", round, id)
		}

		return id
	default:
		return ""
	}
}

// One worker runs per host, so each worker is its own node.
func mapRegistrations(tasks []*api.TaskTiming) []prove.Registration[string] {
	named := make(map[string]struct{}, len(tasks))
	for _, task := range tasks {
		named[task.GetWorkerId()] = struct{}{}
	}

	workerIDs := slices.SortedFunc(maps.Keys(named), func(a, b string) int {
		return cmp.Or(cmp.Compare(workerRank(a), workerRank(b)), cmp.Compare(a, b))
	})

	registrations := make([]prove.Registration[string], len(workerIDs))
	for index, workerID := range workerIDs {
		registrations[index] = prove.Registration[string]{Key: workerID, Name: workerID, Host: workerID}
	}

	return registrations
}

// An id of another shape sorts last.
func workerRank(workerID string) int {
	var (
		rank  int
		label string
	)
	if _, err := fmt.Sscanf(workerID, deploy.WorkerNameFormat, &rank, &label); err != nil {
		return math.MaxInt
	}

	return rank
}

package prove

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
)

const pipelineSchemaVersion = 2

// NetworkTransportLabel is the breakdown label of the time that a task spends between the coordinator and a worker.
const NetworkTransportLabel = "Network Transport"

// The Phase constants name the phases of a TaskKind. The frontend colors by phase, shades by legend entry, and titles
// each bar by kind.
const (
	PhaseExecution = "execution"
	PhaseWitness   = "witness"
	PhaseBase      = "base"
	PhaseRecursion = "recursion"
	PhaseWrap      = "wrap"
)

// Pipeline is the timeline of one proof in the schema that benchmarkoor/ui/src/utils/pipeline.ts reads.
type Pipeline struct {
	SchemaVersion int        `json:"schemaVersion"` //nolint:tagliatelle // the benchmarkoor UI reads this key
	Kinds         []TaskKind `json:"kinds"`
	Breakdown     []string   `json:"breakdown"`
	Workers       []Worker   `json:"workers"`
	Tasks         []Task     `json:"tasks"`
}

// TaskKind names one kind of task. Kinds of one legend entry share one shade, so they share a phase.
// The tasks of one worker, one row group, and one id share a row.
type TaskKind struct {
	Name   string `json:"name"`
	Label  string `json:"label"`
	Legend string `json:"legend"`
	Row    string `json:"row"`
	Phase  string `json:"phase"`
}

// Worker is one worker of the cluster and the node that it runs on.
type Worker struct {
	Name string `json:"name"`
	Node string `json:"node"`
}

// Task is one task of the timeline. Kind and Worker index the lists of the pipeline, and the times count from the proof start.
type Task struct {
	Kind       int
	Worker     int
	ID         string
	StartMs    int64
	DurationMs int64
	// Breakdown pairs an index into Pipeline.Breakdown with milliseconds.
	Breakdown [][2]int64
	// Segments are [index into Pipeline.Breakdown, startUs, durationUs, depth].
	Segments [][4]int64
}

// MarshalJSON writes the task as a row, which keeps a timeline of thousands of tasks small.
//
//nolint:gocritic // a value receiver lets encoding/json call MarshalJSON on a Task that is not addressable
func (t Task) MarshalJSON() ([]byte, error) {
	breakdown := t.Breakdown
	if breakdown == nil {
		breakdown = [][2]int64{}
	}

	row := []any{t.Kind, t.Worker, t.ID, t.StartMs, t.DurationMs, breakdown}
	if t.Segments != nil {
		row = append(row, t.Segments)
	}

	return json.Marshal(row)
}

// Registration lists one worker. Key is what a task result names its worker by, and Host groups the workers into nodes.
type Registration[Key comparable] struct {
	Key  Key
	Name string
	Host string
}

// PipelineBuilder collects the tasks of one proof into a Pipeline.
type PipelineBuilder[Key comparable] struct {
	workers     []Worker
	workerIndex map[Key]int
	tasks       []Task
	unlisted    error
}

// NewPipelineBuilder returns a builder for the workers of registrations. Nodes are node1 and up in the order that the
// registrations first name each host.
func NewPipelineBuilder[Key comparable](registrations []Registration[Key]) *PipelineBuilder[Key] {
	builder := &PipelineBuilder[Key]{
		workers:     make([]Worker, 0, len(registrations)),
		workerIndex: make(map[Key]int, len(registrations)),
		tasks:       []Task{},
	}

	nodes := make(map[string]string, len(registrations))
	for _, registration := range registrations {
		node, named := nodes[registration.Host]
		if !named {
			node = fmt.Sprintf("node%d", len(nodes)+1)
			nodes[registration.Host] = node
		}

		builder.workerIndex[registration.Key] = len(builder.workers)
		builder.workers = append(builder.workers, Worker{Name: registration.Name, Node: node})
	}

	return builder
}

// Place adds a task and returns its start. A start before the proof start clamps to zero. A zero-length task is
// skipped and returns its end. A worker without a registration fails Pipeline.
func (builder *PipelineBuilder[Key]) Place(kind int, worker Key, id string, endMs, durationMs int64, breakdown [][2]int64, segments [][4]int64) int64 {
	index, listed := builder.workerIndex[worker]
	if !listed && builder.unlisted == nil {
		builder.unlisted = fmt.Errorf("task of worker %v, which the coordinator does not list", worker)
	}

	startMs, endMs := max(endMs-durationMs, 0), max(endMs, 0)
	if startMs >= endMs {
		return endMs
	}

	builder.tasks = append(builder.tasks, Task{
		Kind:       kind,
		Worker:     index,
		ID:         id,
		StartMs:    startMs,
		DurationMs: endMs - startMs,
		Breakdown:  breakdown,
		Segments:   segments,
	})

	return startMs
}

// NetworkTransportMs returns the time of the dispatch leg and the reply leg of a task. The two legs read two clocks,
// so a skew that makes the sum negative clamps to zero.
func NetworkTransportMs(coordinatorStartMs, workerStartMs, workerEndMs, coordinatorEndMs int64) int64 {
	return max(coordinatorEndMs-workerEndMs+workerStartMs-coordinatorStartMs, 0)
}

// Pipeline returns the timeline with the tasks in start order. The frontend walks Tasks and Workers with no nil guard.
func (builder *PipelineBuilder[Key]) Pipeline(kinds []TaskKind, breakdown []string) (*Pipeline, error) {
	if builder.unlisted != nil {
		return nil, builder.unlisted
	}

	slices.SortStableFunc(builder.tasks, func(a, b Task) int {
		return cmp.Or(cmp.Compare(a.StartMs, b.StartMs), cmp.Compare(a.Kind, b.Kind))
	})

	return &Pipeline{
		SchemaVersion: pipelineSchemaVersion,
		Kinds:         kinds,
		Breakdown:     breakdown,
		Workers:       builder.workers,
		Tasks:         builder.tasks,
	}, nil
}

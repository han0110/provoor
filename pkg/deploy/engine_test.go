package deploy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/mount"

	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/docker/dockertest"
)

const (
	toyRole   = "toy"
	toyWorker = "toy-worker"
	openvm    = "openvm"
)

var (
	toyLabel     = map[string]string{docker.Label: toyRole}
	sidecarLabel = map[string]string{docker.Label: string(docker.Sidecar)}
	seeded       = map[string]map[string]string{
		"container/postgres":              nil,
		"volume/data":                     nil,
		"container/provoor-estimate-8000": {docker.Label: string(docker.Estimate)},
	}
	gpu0 = GPU{DeviceIDs: []int{0}}
)

type snapshots = map[string]map[string]map[string]string

// toy has a coordinator on the first host and one worker on each host.
type toy struct {
	cfg        Config
	workerCmd  string
	resolveErr error

	mu       sync.Mutex
	prepares map[string]int
}

func newToy() *toy {
	return &toy{
		cfg: Config{
			Zkvm: toyRole, ZkvmVersion: "1", Image: toyRole, ImageTag: "1",
			Coordinator: Node{SSH: "a"},
			Workers:     []Worker{{Node: Node{SSH: "a"}}, {Node: Node{SSH: "b"}}},
			Telemetry:   Telemetry{Sidecars: []Sidecar{{SSH: "a", Kind: sidecarDCGM}, {SSH: "b", Kind: sidecarNode}}},
		},
		workerCmd: "work",
		prepares:  map[string]int{},
	}
}

func (t *toy) prepared() map[string]int {
	t.mu.Lock()
	defer t.mu.Unlock()

	return maps.Clone(t.prepares)
}

func (t *toy) Base() *Config { return &t.cfg }

func (t *toy) Resolve(context.Context) error { return t.resolveErr }

func (t *toy) Containers() []Deployed {
	deployed := make([]Deployed, 0, 1+len(t.cfg.Workers))

	deployed = append(deployed, Deployed{Host: t.cfg.Coordinator.SSH, Name: "toy-coordinator", Label: CoordinatorName})
	for i, worker := range t.cfg.Workers {
		deployed = append(deployed, Deployed{Host: worker.SSH, Name: toyWorker, Label: WorkerName(i, gpu0), Volumes: []string{"provoor-toy-cache-1"}})
	}

	return deployed
}

func (t *toy) Prepare(ctx context.Context, _ *slog.Logger, host *docker.Host, out *docker.Output) error {
	job := t.container("toy-job", "prepare")
	job.HostConfig.Mounts = []mount.Mount{{Type: mount.TypeVolume, Source: "provoor-toy-cache-1", Target: "/cache"}}

	writer := out.Prefixed(docker.HostName(host.SSH))
	defer writer.Flush()

	t.mu.Lock()
	t.prepares[host.SSH]++
	t.mu.Unlock()

	return host.Run(ctx, &job, writer)
}

func (t *toy) Services(facts map[string]docker.Facts) ([]Service, error) {
	for ssh, hostFacts := range facts {
		worker := slices.ContainsFunc(t.cfg.Workers, func(worker Worker) bool { return worker.SSH == ssh })
		if slices.Contains(hostFacts.GPUs, 0) != worker {
			return nil, fmt.Errorf("gpu 0 on %s is %v, want %v", ssh, !worker, worker)
		}
	}

	services := []Service{{
		Host: t.cfg.Coordinator.SSH, Label: CoordinatorName, Container: t.container("toy-coordinator", "coordinate"),
		Ports: []int{7000}, Ready: docker.Probe{Ports: []int{7000}}, Timeout: time.Second,
	}}
	spec := t.container(toyWorker, t.workerCmd)
	spec.HostConfig.RestartPolicy = container.RestartPolicy{Name: container.RestartPolicyOnFailure}

	for i, worker := range t.cfg.Workers {
		services = append(services, Service{
			Host: worker.SSH, Label: WorkerName(i, gpu0), Container: spec,
			Ports: []int{7001}, Ready: docker.Probe{LogLine: "registered"}, Timeout: time.Second,
		})
	}

	return services, nil
}

func (t *toy) container(name, cmd string) docker.Container {
	return docker.Container{
		Name:       name,
		Role:       toyRole,
		Config:     &container.Config{Image: t.cfg.ImageRef(), Cmd: []string{cmd}},
		HostConfig: &container.HostConfig{},
	}
}

func newCluster() map[string]*dockertest.Daemon {
	daemons := map[string]*dockertest.Daemon{}

	for _, ssh := range []string{"a", "b"} {
		daemon := dockertest.New()
		daemon.AddContainer("postgres", nil, true)
		daemon.AddVolume("data", nil)
		daemon.AddContainer("provoor-estimate-8000", map[string]string{docker.Label: string(docker.Estimate)}, true)
		daemon.Listening(7000)
		answer(daemon, nil, -1)
		daemons[ssh] = daemon
	}

	return daemons
}

// answer makes the facts container report the busy ports and GPU 0 when it requests the GPUs,
// fails the setup job next to a worker, and makes each sidecar exit with sidecarExitCode.
func answer(daemon *dockertest.Daemon, busy []int, sidecarExitCode int) {
	listening := strings.Trim(strings.Join(strings.Fields(fmt.Sprint(busy)), ","), "[]")

	daemon.OnRun(func(name string, _ []string) (int, string) {
		switch {
		case name == "provoor-facts":
			gpus := ""
			if _, host, _, _ := daemon.Created(name); len(host.DeviceRequests) > 0 {
				gpus = "0"
			}
			// A worker listens on its port, also in a crash loop.
			if _, _, _, ok := daemon.Created(toyWorker); ok {
				listening += ",7001"
			}

			return 0, "cpus=4\nnuma=1\ngpus=" + gpus + "\nlistening=" + listening
		case name == "toy-job":
			if _, _, _, ok := daemon.Created(toyWorker); ok {
				return 1, "the worker holds the gpu"
			}

			return 0, "prepared"
		case name == toyWorker:
			return -1, "registered"
		case strings.HasPrefix(name, "provoor-dcgm-"), strings.HasPrefix(name, "provoor-node-"):
			return sidecarExitCode, "exporter"
		}

		return -1, ""
	})
}

// engineFor logs to logs, and the sidecars of its cluster settle fast.
func engineFor(daemons map[string]*dockertest.Daemon, logs io.Writer) *Engine {
	engine := NewEngine(slog.New(slog.NewTextHandler(logs, nil)), func(_ context.Context, ssh string) (*docker.Host, error) {
		daemon, ok := daemons[ssh]
		if !ok {
			return nil, fmt.Errorf("docker daemon on %s is unreachable", ssh)
		}

		return docker.New(ssh, daemon), nil
	})
	engine.sidecarStable = 10 * time.Millisecond

	return engine
}

func logValues(logs, msg, key string) []string {
	var values []string

	for line := range strings.Lines(logs) {
		if !strings.Contains(line, `msg="`+msg+`"`) {
			continue
		}

		for field := range strings.FieldsSeq(line) {
			if value, ok := strings.CutPrefix(field, key+"="); ok {
				values = append(values, value)
			}
		}
	}

	return values
}

func withVolume(volume bool) map[string]map[string]string {
	want := maps.Clone(seeded)
	if volume {
		want["volume/provoor-toy-cache-1"] = toyLabel
	}

	return want
}

func expectSnapshots(t *testing.T, daemons map[string]*dockertest.Daemon, want snapshots, step string) {
	t.Helper()

	for ssh, w := range want {
		if got := daemons[ssh].Snapshot(); !reflect.DeepEqual(got, w) {
			t.Errorf("%s, snapshot of %s = %v, want %v", step, ssh, got, w)
		}
	}
}

func clusterIDs(t *testing.T, daemons map[string]*dockertest.Daemon) map[string]string {
	t.Helper()

	ids := map[string]string{}

	for ssh, daemon := range daemons {
		for key, labels := range daemon.Snapshot() {
			name, ok := strings.CutPrefix(key, "container/")
			if !ok || labels[docker.Label] != toyRole && labels[docker.Label] != string(docker.Sidecar) {
				continue
			}

			inspect, err := daemon.ContainerInspect(context.Background(), name)
			if err != nil {
				t.Fatal(err)
			}

			if inspect.State.Running {
				ids[ssh+"/"+name] = inspect.ID
			}
		}
	}

	return ids
}

var other = map[string]string{"a": "b", "b": "a"}

var clusterNames = []string{"a/provoor-dcgm-a", "a/toy-coordinator", "a/toy-worker", "b/provoor-node-b", "b/toy-worker"}

func roles(snapshot map[string]map[string]string) map[string]string {
	values := map[string]string{}
	for key, labels := range snapshot {
		values[key] = labels[docker.Label]
	}

	return values
}

// upRoles is the state of each host after a good Up.
func upRoles() map[string]map[string]string {
	up := map[string]map[string]string{"a": roles(withVolume(true)), "b": roles(withVolume(true))}

	for _, name := range clusterNames {
		ssh, container, _ := strings.Cut(name, "/")

		up[ssh]["container/"+container] = toyRole
		if strings.HasPrefix(container, "provoor-") {
			up[ssh]["container/"+container] = string(docker.Sidecar)
		}
	}

	return up
}

func TestUpFaultSweep(t *testing.T) {
	ctx := context.Background()
	sidecarOf := map[string]string{"a": "container/provoor-dcgm-a", "b": "container/provoor-node-b"}

	for _, faulty := range []string{"a", "b"} {
		failed, leftJobs := 0, 0
		tolerated := map[string]int{}

		for n := 1; ; n++ {
			daemons := newCluster()
			b := newToy()

			var logs bytes.Buffer

			engine := engineFor(daemons, &logs)
			daemons[faulty].FailAt(n)

			err := engine.Up(ctx, b, io.Discard)

			daemons[faulty].FailAt(0)

			if daemons[faulty].Calls() < n {
				if err != nil {
					t.Fatalf("Up without a fault = %v", err)
				}

				checkGoodRun(t, engine, daemons, b)

				break
			}

			step := fmt.Sprintf("fault at call %d on %s", n, faulty)

			if err == nil {
				up := upRoles()
				if got := roles(daemons[other[faulty]].Snapshot()); !reflect.DeepEqual(got, up[other[faulty]]) {
					t.Errorf("%s, Up = nil and %s holds %v, want %v", step, other[faulty], got, up[other[faulty]])
				}

				got := roles(daemons[faulty].Snapshot())
				warned := strings.Contains(logs.String(), `msg="Telemetry unavailable"`)
				site := ""

				switch {
				case warned:
					site = "sidecar"

					delete(up[faulty], sidecarOf[faulty])
				case reflect.DeepEqual(got, up[faulty]):
					// A fault of the sidecar pull or of the last close leaves the full state.
					site = "full state"
				}

				if site == "" || !reflect.DeepEqual(got, up[faulty]) {
					t.Errorf("%s, Up = nil at site %q and %s holds %v, want %v", step, site, faulty, got, up[faulty])
				}

				tolerated[site]++
			} else {
				failed++
				// The toy volume is a cache, so it can stay after a failure.
				for ssh, daemon := range daemons {
					got := daemon.Snapshot()
					for _, job := range []string{"container/provoor-facts", "container/toy-job"} {
						if _, ok := got[job]; ok {
							leftJobs++

							delete(got, job)
						}
					}

					if !reflect.DeepEqual(got, withVolume(false)) && !reflect.DeepEqual(got, withVolume(true)) {
						t.Errorf("%s, snapshot of %s = %v, want the seed and at most the toy volume", step, ssh, got)
					}
				}
			}

			if err := engine.Down(ctx, b, true); err != nil {
				t.Errorf("%s, Down = %v", step, err)
			}

			expectSnapshots(t, daemons, snapshots{"a": seeded, "b": seeded}, step+" and Down")
		}
		// A failed cleanup of the facts probe or the Prepare job, three calls each, fails Up and
		// leaves the job to Down.
		if failed == 0 || leftJobs != 6 || tolerated["full state"] != 2 || tolerated["sidecar"] == 0 {
			t.Errorf("faults on %s failed %d runs, left %d jobs, and were tolerated at %v", faulty, failed, leftJobs, tolerated)
		}

		t.Logf("host %s: %d faults failed Up, %d left a job, tolerated at %v", faulty, failed, leftJobs, tolerated)
	}
}

// No fault of an Up over a running cluster removes a kept container.
func TestSecondUpFaultSweep(t *testing.T) {
	ctx := context.Background()

	for _, faulty := range []string{"a", "b"} {
		for n := 1; ; n++ {
			daemons := newCluster()

			engine := engineFor(daemons, io.Discard)
			if err := engine.Up(ctx, newToy(), io.Discard); err != nil {
				t.Fatal(err)
			}

			ids := clusterIDs(t, daemons)
			first := daemons[faulty].Calls()
			daemons[faulty].FailAt(first + n)

			_ = engine.Up(ctx, newToy(), io.Discard)

			daemons[faulty].FailAt(0)

			if got := clusterIDs(t, daemons); !reflect.DeepEqual(got, ids) {
				t.Errorf("fault at call %d of the second Up on %s changed the containers %v to %v", n, faulty, ids, got)
			}

			if daemons[faulty].Calls() < first+n {
				break
			}
		}
	}
}

func checkGoodRun(t *testing.T, engine *Engine, daemons map[string]*dockertest.Daemon, b *toy) {
	t.Helper()

	ctx := context.Background()

	ids := clusterIDs(t, daemons)
	if got := slices.Sorted(maps.Keys(ids)); !slices.Equal(got, clusterNames) {
		t.Fatalf("containers after Up = %v, want %v", got, clusterNames)
	}

	answer(daemons["a"], []int{7000, 7001}, -1)

	if err := engine.Up(ctx, b, io.Discard); err != nil {
		t.Fatalf("second Up over the ports of the kept services = %v", err)
	}

	if got := clusterIDs(t, daemons); !reflect.DeepEqual(got, ids) {
		t.Errorf("second Up changed the containers %v to %v", ids, got)
	}

	if got := b.prepared(); !reflect.DeepEqual(got, map[string]int{"a": 1, "b": 1}) {
		t.Errorf("Prepare ran %v times after the second Up, want once on each host", got)
	}

	answer(daemons["a"], nil, -1)

	if err := daemons["a"].ContainerRemove(ctx, "toy-coordinator", container.RemoveOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	// The worker of b crashes in a loop.
	daemons["b"].OnRun(func(string, []string) (int, string) { return 1, "crash" })

	if err := errors.Join(daemons["b"].ContainerStop(ctx, toyWorker, container.StopOptions{}),
		daemons["b"].ContainerStart(ctx, toyWorker, container.StartOptions{})); err != nil {
		t.Fatal(err)
	}

	answer(daemons["b"], nil, -1)

	if err := engine.Up(ctx, b, io.Discard); err != nil {
		t.Fatalf("Up without the coordinator of a and with the worker of b in restart backoff = %v", err)
	}

	if got := b.prepared(); !reflect.DeepEqual(got, map[string]int{"a": 1, "b": 2}) {
		t.Errorf("Prepare ran %v times after the coordinator of a went and the worker of b crashed, want a second run on b only", got)
	}

	if got := slices.Sorted(maps.Keys(clusterIDs(t, daemons))); !slices.Equal(got, clusterNames) {
		t.Errorf("containers after the third Up = %v, want %v", got, clusterNames)
	}
	// The worker of b stops, and a foreign process listens on its port.
	answer(daemons["b"], []int{7001}, -1)

	if err := daemons["b"].ContainerStop(ctx, toyWorker, container.StopOptions{}); err != nil {
		t.Fatal(err)
	}

	if err := engine.Up(ctx, b, io.Discard); err == nil || !strings.Contains(err.Error(), "port 7001 on b") {
		t.Errorf("Up with a foreign process on the port of the stopped worker of b = %v, want the busy port", err)
	}

	if got := b.prepared(); !reflect.DeepEqual(got, map[string]int{"a": 1, "b": 2}) {
		t.Errorf("Prepare ran %v times after the busy port, want no new run", got)
	}

	if err := engine.Down(ctx, b, false); err != nil {
		t.Fatal(err)
	}

	expectSnapshots(t, daemons, snapshots{"a": withVolume(true), "b": withVolume(true)}, "after Down")
	answer(daemons["b"], nil, -1)

	b.cfg.Workers = b.cfg.Workers[1:]
	if err := engine.Up(ctx, b, io.Discard); err != nil {
		t.Fatalf("Up with the coordinator alone on a = %v", err)
	}

	if err := engine.Down(ctx, b, true); err != nil {
		t.Fatal(err)
	}

	expectSnapshots(t, daemons, snapshots{"a": seeded, "b": seeded}, "after Down with volumes")
}

// A fault in Down on a host leaves only the resource that it hit, or each
// resource of a failed listing.
func TestDownFaultSweep(t *testing.T) {
	ctx := context.Background()

	for _, faulty := range []string{"a", "b"} {
		for n := 1; ; n++ {
			daemons := newCluster()

			engine := engineFor(daemons, io.Discard)
			if err := engine.Up(ctx, newToy(), io.Discard); err != nil {
				t.Fatal(err)
			}

			containers := map[string]string{}

			for key, role := range upRoles()[faulty] {
				if _, ok := seeded[key]; !ok && strings.HasPrefix(key, "container/") {
					containers[key] = role
				}
			}

			first := daemons[faulty].Calls()
			daemons[faulty].FailAt(first + n)

			err := engine.Down(ctx, newToy(), true)

			daemons[faulty].FailAt(0)
			fired := daemons[faulty].Calls() >= first+n
			step := fmt.Sprintf("fault at call %d of Down on %s", n, faulty)
			expectSnapshots(t, daemons, snapshots{other[faulty]: seeded}, step)

			left := roles(daemons[faulty].Snapshot())
			for key := range seeded {
				delete(left, key)
			}

			switch {
			case !fired || err == nil && n == daemons[faulty].Calls()-first:
				if err != nil || len(left) != 0 {
					t.Errorf("%s, Down = %v and left %v, want nil and nothing", step, err, left)
				}
			case err == nil || !strings.Contains(err.Error(), "down on "+faulty):
				t.Errorf("%s, Down = %v, want an error that names %s", step, err, faulty)
			case strings.Contains(err.Error(), "listing containers"):
				if !reflect.DeepEqual(left, containers) {
					t.Errorf("%s, Down left %v, want %v", step, left, containers)
				}
			case strings.Contains(err.Error(), "listing volumes"):
				if !reflect.DeepEqual(left, map[string]string{"volume/provoor-toy-cache-1": toyRole}) {
					t.Errorf("%s, Down left %v, want the volume", step, left)
				}
			case len(left) != 1:
				t.Errorf("%s, Down = %v and left %v, want only the resource of the fault", step, err, left)
			}

			if !fired {
				break
			}
		}
	}
}

func TestDownOrder(t *testing.T) {
	for zkvm, workers := range map[string][]string{"zisk": {"zisk-worker"}, openvm: {"openvm-worker-0", "openvm-worker-1"}} {
		names := append(workers, zkvm+"-coordinator", "provoor-dcgm-a", "provoor-node-a")
		daemon := dockertest.New()

		for _, name := range names {
			role := zkvm
			if strings.HasPrefix(name, "provoor-") {
				role = string(docker.Sidecar)
			}

			daemon.AddContainer(name, map[string]string{docker.Label: role}, true)
		}

		b := newToy()
		b.cfg.Zkvm, b.cfg.Workers, b.cfg.Telemetry = zkvm, []Worker{{Node: Node{SSH: "a"}}}, Telemetry{}

		var logs bytes.Buffer
		if err := engineFor(map[string]*dockertest.Daemon{"a": daemon}, &logs).Down(context.Background(), b, false); err != nil {
			t.Fatal(err)
		}

		if removed := logValues(logs.String(), "Container removed", "container"); !slices.Equal(removed, names) {
			t.Errorf("%s, Down removed %v, want %v", zkvm, removed, names)
		}
	}
}

// The sidecars stay on b, where an older binary left a container of another cluster.
func TestDownAfterKilledUp(t *testing.T) {
	daemons := newCluster()
	a := daemons["a"]
	a.AddContainer("toy-coordinator", toyLabel, true)
	a.AddContainer("toy-job", toyLabel, true)
	a.AddContainer("provoor-facts", sidecarLabel, false)
	a.AddVolume("provoor-toy-cache-1", toyLabel)
	// The containers of an older binary carry an empty label value.
	b := daemons["b"]
	for _, name := range []string{toyWorker, "provoor-node-b", "other-x"} {
		b.AddContainer(name, map[string]string{docker.Label: ""}, true)
	}

	var logs bytes.Buffer
	if err := engineFor(daemons, &logs).Down(context.Background(), newToy(), false); err != nil {
		t.Fatal(err)
	}

	other := maps.Clone(seeded)
	other["container/other-x"] = map[string]string{docker.Label: ""}
	other["container/provoor-node-b"] = map[string]string{docker.Label: ""}
	expectSnapshots(t, daemons, snapshots{"a": withVolume(true), "b": other}, "after Down")

	if kept := logValues(logs.String(), "Sidecars kept, another cluster runs on this host", "host"); !slices.Equal(kept, []string{"b"}) {
		t.Errorf("Down logged the kept sidecars of %v, want b only\n%s", kept, logs.String())
	}
}

func TestUpStopsOnResolveError(t *testing.T) {
	b := newToy()
	b.resolveErr = errors.New("guest is missing")

	engine := NewEngine(slog.New(slog.DiscardHandler), func(_ context.Context, ssh string) (*docker.Host, error) {
		t.Errorf("Up dialed %q after a failed Resolve", ssh)

		return nil, errors.New("unexpected dial")
	})
	if err := engine.Up(context.Background(), b, io.Discard); !errors.Is(err, b.resolveErr) {
		t.Errorf("Up = %v, want the Resolve error", err)
	}
}

// A refused Up changes no resource and runs no Prepare.
func TestUpRefusals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		upFirst bool
		dryRun  bool // DryRun refuses it with the error of Up
		setup   func(daemons map[string]*dockertest.Daemon, b *toy)
		want    string
	}{
		{name: "one daemon under two names", dryRun: true, want: "a and devops@a", setup: func(daemons map[string]*dockertest.Daemon, b *toy) {
			daemons["devops@a"] = daemons["a"]
			b.cfg.Workers = []Worker{{Node: Node{SSH: "a"}}, {Node: Node{SSH: "devops@a"}}}
		}},
		{name: "changed specification", upFirst: true, want: "another specification, run provoor down", setup: func(_ map[string]*dockertest.Daemon, b *toy) {
			b.workerCmd = "work-v2"
		}},
		{name: "busy port", want: "port 7001 on b", setup: func(daemons map[string]*dockertest.Daemon, _ *toy) {
			answer(daemons["b"], []int{7001}, -1)
		}},
		{name: "other cluster on b and a stopped coordinator on a", upFirst: true, dryRun: true, want: "another cluster", setup: func(daemons map[string]*dockertest.Daemon, _ *toy) {
			_ = daemons["a"].ContainerStop(context.Background(), "toy-coordinator", container.StopOptions{})
			daemons["b"].AddContainer("openvm-worker-0", map[string]string{docker.Label: openvm}, true)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			daemons := newCluster()
			engine := engineFor(daemons, io.Discard)

			b := newToy()
			if tc.upFirst {
				if err := engine.Up(ctx, b, io.Discard); err != nil {
					t.Fatal(err)
				}
			}

			tc.setup(daemons, b)

			before, ids, prepared := snapshots{}, clusterIDs(t, daemons), b.prepared()
			for ssh, daemon := range daemons {
				before[ssh] = daemon.Snapshot()
			}

			dryRunErr := engine.DryRun(ctx, b, io.Discard)

			err := engine.Up(ctx, b, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Up = %v, want %q", err, tc.want)
			}

			if tc.dryRun && (dryRunErr == nil || dryRunErr.Error() != err.Error()) {
				t.Errorf("DryRun = %v, want the error of Up %v", dryRunErr, err)
			}

			expectSnapshots(t, daemons, before, "after Up")

			if got := clusterIDs(t, daemons); !reflect.DeepEqual(got, ids) {
				t.Errorf("the refused Up changed the containers %v to %v", ids, got)
			}

			if got := b.prepared(); !reflect.DeepEqual(got, prepared) {
				t.Errorf("Prepare ran %v times, want %v", got, prepared)
			}
		})
	}
}

// DryRun prints the plan of Up and makes only read-only daemon calls.
func TestDryRun(t *testing.T) {
	readOnly := []string{"Close", "Info", "ImageInspect", "ContainerList", "ContainerInspect", "VolumeInspect", "VolumeList"}

	for _, tc := range []struct {
		name  string
		setup func(ctx context.Context, engine *Engine, daemons map[string]*dockertest.Daemon) error
		want  string
	}{
		{
			name: "fresh hosts",
			setup: func(_ context.Context, _ *Engine, daemons map[string]*dockertest.Daemon) error {
				for _, daemon := range daemons {
					daemon.RemoveImage("toy:1")
				}

				return nil
			},
			want: `NODE      KIND        NAME                  STATE     ACTION
a         image       toy:1                 absent    pull
a         volume      provoor-toy-cache-1   absent    create
a         setup       toy                   -         run
a         container   toy-coordinator       absent    create
a         container   toy-worker            absent    create
a         container   provoor-dcgm-a        absent    create
b         image       toy:1                 absent    pull
b         volume      provoor-toy-cache-1   absent    create
b         setup       toy                   -         run
b         container   toy-worker            absent    create
b         container   provoor-node-b        absent    create
`,
		},
		{
			name: "running cluster",
			setup: func(ctx context.Context, engine *Engine, _ map[string]*dockertest.Daemon) error {
				return engine.Up(ctx, newToy(), io.Discard)
			},
			want: `NODE      KIND        NAME                  STATE     ACTION
a         image       toy:1                 present   pull
a         volume      provoor-toy-cache-1   present   keep
a         setup       toy                   -         skip
a         container   toy-coordinator       running   keep
a         container   toy-worker            running   keep
a         container   provoor-dcgm-a        running   keep
b         image       toy:1                 present   pull
b         volume      provoor-toy-cache-1   present   keep
b         setup       toy                   -         skip
b         container   toy-worker            running   keep
b         container   provoor-node-b        running   keep
`,
		},
		{
			name: "stopped worker on b",
			setup: func(ctx context.Context, engine *Engine, daemons map[string]*dockertest.Daemon) error {
				if err := engine.Up(ctx, newToy(), io.Discard); err != nil {
					return err
				}

				return daemons["b"].ContainerStop(ctx, toyWorker, container.StopOptions{})
			},
			want: `NODE      KIND        NAME                  STATE     ACTION
a         image       toy:1                 present   pull
a         volume      provoor-toy-cache-1   present   keep
a         setup       toy                   -         skip
a         container   toy-coordinator       running   keep
a         container   toy-worker            running   keep
a         container   provoor-dcgm-a        running   keep
b         image       toy:1                 present   pull
b         volume      provoor-toy-cache-1   present   keep
b         setup       toy                   -         run
b         container   toy-worker            exited    replace
b         container   provoor-node-b        running   keep
`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			daemons := newCluster()
			engine := engineFor(daemons, io.Discard)

			if err := tc.setup(ctx, engine, daemons); err != nil {
				t.Fatal(err)
			}

			before, calls := snapshots{}, map[string]int{}
			for ssh, daemon := range daemons {
				before[ssh], calls[ssh] = daemon.Snapshot(), daemon.Calls()
			}

			var out bytes.Buffer
			if err := engine.DryRun(ctx, newToy(), &out); err != nil {
				t.Fatal(err)
			}

			if out.String() != tc.want {
				t.Errorf("DryRun printed\n%s\nwant\n%s", out.String(), tc.want)
			}

			expectSnapshots(t, daemons, before, "after DryRun")

			for ssh, daemon := range daemons {
				for _, method := range daemon.Methods()[calls[ssh]:] {
					if !slices.Contains(readOnly, method) {
						t.Errorf("DryRun called %s on %s", method, ssh)
					}
				}
			}
		})
	}
}

func TestDownUnreachableHost(t *testing.T) {
	ctx := context.Background()
	daemons := newCluster()

	engine := engineFor(daemons, io.Discard)
	if err := engine.Up(ctx, newToy(), io.Discard); err != nil {
		t.Fatal(err)
	}

	delete(daemons, "b")

	err := engine.Down(ctx, newToy(), true)
	if err == nil || !strings.Contains(err.Error(), "daemon on b") {
		t.Errorf("Down = %v, want the unreachable host b", err)
	}

	expectSnapshots(t, daemons, snapshots{"a": seeded}, "after Down")
}

func TestPsAndLogs(t *testing.T) {
	ctx := context.Background()
	daemons := newCluster()
	daemons[""] = daemons["a"]
	engine := engineFor(daemons, io.Discard)

	b := newToy()
	if err := engine.Up(ctx, b, io.Discard); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		run  func(w io.Writer) error
		want []string // the first two fields of each line, sorted
	}{
		{
			"ps", func(w io.Writer) error { return engine.Ps(ctx, b, true, w) },
			[]string{"NODE NAME", "a provoor-dcgm-a", "a toy-coordinator", "a toy-worker", "b provoor-node-b", "b toy-worker"},
		},
		{
			"logs", func(w io.Writer) error { return engine.Logs(ctx, b, false, false, w) },
			[]string{"[provoor-dcgm-a] exporter", "[provoor-node-b] exporter", "[worker_0-gpu_0] registered", "[worker_1-gpu_0] registered"},
		},
		{
			"ps of the local daemon", func(w io.Writer) error { return engine.Ps(ctx, nil, true, w) },
			[]string{"NODE NAME", "local provoor-dcgm-a", "local provoor-estimate-8000", "local toy-coordinator", "local toy-worker"},
		},
	} {
		var out bytes.Buffer
		if err := tc.run(&out); err != nil {
			t.Fatal(err)
		}

		var rows []string
		for line := range strings.Lines(out.String()) {
			rows = append(rows, strings.Join(strings.Fields(line)[:2], " "))
		}

		slices.Sort(rows)

		if !slices.Equal(rows, tc.want) {
			t.Errorf("%s rows = %v, want %v", tc.name, rows, tc.want)
		}
	}
}

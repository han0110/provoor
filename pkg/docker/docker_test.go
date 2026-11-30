package docker_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/api/types/volume"

	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/docker/dockertest"
)

var _ docker.API = (*dockertest.Daemon)(nil)

const (
	zisk            = "zisk"
	cacheVolume     = "provoor-zisk-cache-1.4.0"
	crash           = "crash"
	ziskWorker      = "zisk-worker"
	ziskCoordinator = "zisk-coordinator"
	dcgmSidecar     = "provoor-dcgm-node1"
	nodeSidecar     = "provoor-node-node1"
	notReady        = "not ready after"
	node1           = "node1"
)

func newHost(t *testing.T) (*docker.Host, *dockertest.Daemon) {
	t.Helper()

	daemon := dockertest.New()

	return docker.New("user@node1", daemon), daemon
}

func service(name string, cmd ...string) docker.Container {
	return docker.Container{
		Name:       name,
		Role:       zisk,
		Config:     &container.Config{Image: "zisk:1.4.0", Cmd: cmd},
		HostConfig: &container.HostConfig{},
	}
}

func TestEnsure(t *testing.T) {
	ctx := context.Background()
	host, daemon := newHost(t)
	worker := service(ziskWorker, "run")
	worker.Stdin = []byte("guest program")
	worker.HostConfig.Mounts = []mount.Mount{{Type: mount.TypeVolume, Source: cacheVolume, Target: "/cache"}}
	expectState := func(c docker.Container, want docker.State) {
		t.Helper()

		if got, err := host.State(ctx, &c); err != nil || got != want {
			t.Errorf("State of %s = %v, %v, want %v", c.Name, got, err, want)
		}
	}

	expectState(worker, docker.Absent)

	if created, err := host.Ensure(ctx, worker); err != nil || !created {
		t.Fatalf("first Ensure = %v, %v, want true", created, err)
	}

	if worker.Config.Labels != nil {
		t.Errorf("Ensure set the labels %v of the caller", worker.Config.Labels)
	}

	config, _, _, created := daemon.Created(ziskWorker)
	if !created || !config.OpenStdin || !config.StdinOnce || !config.AttachStdin || string(daemon.Stdin(ziskWorker)) != "guest program" {
		t.Errorf("config = %+v, want an open stdin that closes after the first attach with the guest program", config)
	}

	snapshot := daemon.Snapshot()

	labels := snapshot["container/zisk-worker"]
	if labels[docker.Label] != zisk || len(labels[docker.SpecLabel]) != 64 {
		t.Errorf("container labels = %v, want the role and a sha256 hash", labels)
	}

	if got := snapshot["volume/provoor-zisk-cache-1.4.0"]; !reflect.DeepEqual(got, map[string]string{docker.Label: zisk}) {
		t.Errorf("volume labels = %v, want the role", got)
	}

	expectState(worker, docker.Kept)

	if created, err := host.Ensure(ctx, worker); err != nil || created {
		t.Errorf("Ensure of the same specification = %v, %v, want false", created, err)
	}

	files, stdin := worker, worker
	files.Files = map[string][]byte{"/guest.elf": []byte("elf")}

	stdin.Stdin = []byte("other guest program")
	for _, changed := range []docker.Container{files, stdin} {
		expectState(changed, docker.Changed)

		if _, err := host.Ensure(ctx, changed); !errors.Is(err, docker.ErrSpecChanged) {
			t.Errorf("Ensure of another specification = %v, want ErrSpecChanged", err)
		}
	}

	daemon.AddContainer(ziskCoordinator, map[string]string{docker.Label: zisk}, false)

	if created, err := host.Ensure(ctx, service(ziskCoordinator)); err != nil || !created {
		t.Errorf("Ensure over a stopped container = %v, %v, want true", created, err)
	}

	daemon.OnRun(func(name string, _ []string) (int, string) {
		if name == "zisk-crash" {
			return 1, crash
		}

		return -1, ""
	})

	crashing := service("zisk-crash")

	crashing.HostConfig.RestartPolicy = container.RestartPolicy{Name: container.RestartPolicyOnFailure}
	for i := range 2 {
		if created, err := host.Ensure(ctx, crashing); err != nil || !created {
			t.Errorf("Ensure %d of a container in restart backoff = %v, %v, want true", i, created, err)
		}
	}

	expectState(crashing, docker.Stale)

	// The calls are the image inspect, the inspect, the create, the copy, and the start.
	for _, step := range []struct {
		name string
		call int
	}{{"copy", 4}, {"start", 5}} {
		failing := service("zisk-" + step.name)
		failing.Files = map[string][]byte{"/guest.elf": []byte("elf")}

		daemon.FailAt(daemon.Calls() + step.call)

		if created, err := host.Ensure(ctx, failing); !created || err == nil || !strings.Contains(err.Error(), step.name) {
			t.Errorf("Ensure with a failed %s = %v, %v, want true and the error", step.name, created, err)
		}
	}
}

func TestEnsureRefusesForeignContainers(t *testing.T) {
	ctx := context.Background()
	host, daemon := newHost(t)
	daemon.AddContainer("zisk-foreign", nil, true)
	daemon.AddContainer("zisk-other", map[string]string{docker.Label: "openvm"}, true)

	for _, name := range []string{"zisk-foreign", "zisk-other"} {
		spec := service(name)
		if _, err := host.Ensure(ctx, spec); err == nil {
			t.Errorf("Ensure over %s = nil, want an error", name)
		}

		if _, err := host.State(ctx, &spec); err == nil {
			t.Errorf("State of %s = nil, want an error", name)
		}

		if _, ok := daemon.Snapshot()["container/"+name]; !ok {
			t.Errorf("Ensure removed %s", name)
		}
	}
}

func TestImageDigest(t *testing.T) {
	ctx := context.Background()
	host, _ := newHost(t)

	const ref = "ghcr.io/eth-act/ere/ere-server-zisk:0.20.2"

	local, err := host.ImageDigest(ctx, ref)
	if err != nil || !strings.HasPrefix(local, "sha256:") {
		t.Fatalf("ImageDigest of a local image = %q, %v, want its id", local, err)
	}

	if err = host.Pull(ctx, ref); err != nil {
		t.Fatal(err)
	}

	pulled, err := host.ImageDigest(ctx, ref)
	if err != nil || !strings.HasPrefix(pulled, "sha256:") || pulled == local {
		t.Errorf("ImageDigest of a pulled image = %q, %v, want its repository digest", pulled, err)
	}
}

// slowWriter holds each write long enough for a cancelled run to return while
// a write is still in flight.
type slowWriter struct {
	mu       sync.Mutex
	text     strings.Builder
	returned bool
	late     bool
}

func (w *slowWriter) Write(data []byte) (int, error) {
	time.Sleep(10 * time.Millisecond)
	w.mu.Lock()
	defer w.mu.Unlock()

	w.late = w.late || w.returned

	return w.text.Write(data)
}

func TestRunRemovesContainer(t *testing.T) {
	for _, tc := range []struct {
		name     string
		exitCode int
		cancel   bool
		want     string
	}{
		{name: "success"},
		{name: "failure", exitCode: 3, want: "exited with code 3"},
		{name: "cancel", exitCode: -1, cancel: true, want: context.Canceled.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, daemon := newHost(t)
			daemon.OnRun(func(string, []string) (int, string) {
				return tc.exitCode, strings.Repeat("line\n", 20)
			})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tc.cancel {
				time.AfterFunc(50*time.Millisecond, cancel)
			}

			out := &slowWriter{}
			setup := service("zisk-setup")
			err := host.Run(ctx, &setup, out)
			out.mu.Lock()
			out.returned = true
			out.mu.Unlock()

			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("Run = %v, want %q", err, tc.want)
			}

			if !tc.cancel && out.text.String() != strings.Repeat("line\n", 20) {
				t.Errorf("output = %q, want 20 lines", out.text.String())
			}

			if _, ok := daemon.Snapshot()["container/zisk-setup"]; ok {
				t.Error("the container remains after Run")
			}

			time.Sleep(50 * time.Millisecond)
			out.mu.Lock()
			defer out.mu.Unlock()

			if out.late {
				t.Error("Run wrote to the output after it returned")
			}
		})
	}
}

func TestEnsureVolume(t *testing.T) {
	ctx := context.Background()
	host, daemon := newHost(t)
	daemon.AddVolume("provoor-zisk-proving-key-1.4.0", map[string]string{docker.Label: zisk})
	daemon.AddVolume("zisk-cache-1.4.0", nil)

	for _, tc := range []struct {
		name  string
		fails bool
	}{
		{name: cacheVolume},
		{name: cacheVolume},
		{name: "provoor-zisk-proving-key-1.4.0"},
		{name: "zisk-cache-1.4.0", fails: true},
	} {
		if err := host.EnsureVolume(ctx, zisk, tc.name); (err != nil) != tc.fails {
			t.Errorf("EnsureVolume(%s) = %v, want failure %v", tc.name, err, tc.fails)
		}
	}

	if got := daemon.Snapshot()["volume/provoor-zisk-cache-1.4.0"]; !reflect.DeepEqual(got, map[string]string{docker.Label: zisk}) {
		t.Errorf("volume labels = %v, want the role", got)
	}

	raced := docker.New("user@node1", lateVolumeDaemon{daemon})
	if err := raced.EnsureVolume(ctx, zisk, "zisk-cache-1.4.0"); err == nil || !strings.Contains(err.Error(), "without the provoor label") {
		t.Errorf("EnsureVolume over a volume that appeared after the inspect = %v, want the refusal", err)
	}
}

// lateVolumeDaemon misses each volume on inspect, as when the volume appears
// between the inspect and the create.
type lateVolumeDaemon struct{ *dockertest.Daemon }

func (lateVolumeDaemon) VolumeInspect(_ context.Context, name string) (volume.Volume, error) {
	return volume.Volume{}, fmt.Errorf("no such volume %s: %w", name, errdefs.ErrNotFound)
}

func TestContainersAndVolumes(t *testing.T) {
	ctx := context.Background()

	host, daemon := newHost(t)
	for name, labels := range map[string]map[string]string{
		ziskWorker:           {docker.Label: zisk},
		dcgmSidecar:          {docker.Label: "sidecar"},
		"openvm-coordinator": {docker.Label: "openvm"},
		ziskCoordinator:      {docker.Label: ""},
		nodeSidecar:          {docker.Label: ""},
		"openvm-worker-0":    {docker.Label: ""},
		"ziskworker":         {docker.Label: ""},
		"ere-server":         {docker.Label: "estimate"},
		"my-zisk-tool":       nil,
	} {
		daemon.AddContainer(name, labels, name != ziskCoordinator)
		daemon.AddVolume(name, labels)
	}

	names := func(role docker.Role, all bool) []string {
		summaries, err := host.Containers(ctx, role, all)
		if err != nil {
			t.Fatal(err)
		}

		names := make([]string, len(summaries))
		for i := range summaries {
			names[i] = strings.TrimPrefix(summaries[i].Names[0], "/")
		}

		return names
	}

	owned := []string{dcgmSidecar, nodeSidecar, ziskCoordinator, ziskWorker}
	for _, tc := range []struct {
		name string
		got  []string
		want []string
	}{
		{"containers of zisk", names(zisk, true), owned},
		{"running containers of zisk", names(zisk, false), []string{dcgmSidecar, nodeSidecar, ziskWorker}},
		{"labeled containers", names("", true), []string{"ere-server", "openvm-coordinator", "openvm-worker-0", dcgmSidecar, nodeSidecar, ziskCoordinator, ziskWorker, "ziskworker"}},
	} {
		if !reflect.DeepEqual(tc.got, tc.want) {
			t.Errorf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}

	if got, err := host.Volumes(ctx, zisk); err != nil || !reflect.DeepEqual(got, owned) {
		t.Errorf("Volumes(zisk) = %v, %v, want %v", got, err, owned)
	}

	if host.Remove(ctx, "my-zisk-tool") == nil || host.RemoveVolume(ctx, "my-zisk-tool") == nil {
		t.Error("Remove of an unlabeled container or volume = nil, want an error")
	}

	for _, name := range []string{ziskCoordinator, "missing"} {
		if err := errors.Join(host.Remove(ctx, name), host.RemoveVolume(ctx, name)); err != nil {
			t.Errorf("remove of %s = %v, want nil", name, err)
		}
	}

	snapshot := daemon.Snapshot()
	_, containerLeft := snapshot["container/zisk-coordinator"]

	_, volumeLeft := snapshot["volume/zisk-coordinator"]
	if len(snapshot) != 16 || containerLeft || volumeLeft {
		t.Errorf("snapshot = %v, want each resource but zisk-coordinator", snapshot)
	}
}

func TestRollback(t *testing.T) {
	ctx := context.Background()
	host, daemon := newHost(t)
	worker := service(ziskWorker)

	worker.HostConfig.Mounts = []mount.Mount{
		{Type: mount.TypeVolume, Source: cacheVolume, Target: "/cache"},
		{Type: mount.TypeVolume, Target: "/proofs"},
	}
	if _, err := host.Ensure(ctx, worker); err != nil {
		t.Fatal(err)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	if err := host.Rollback(cancelled); err != nil {
		t.Fatal(err)
	}

	want := map[string]map[string]string{"volume/provoor-zisk-cache-1.4.0": {docker.Label: zisk}}
	if got := daemon.Snapshot(); !reflect.DeepEqual(got, want) {
		t.Errorf("snapshot after Rollback = %v, want %v, the created cache volume", got, want)
	}
}

func TestWaitReportsFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		exitCode  int
		output    string
		restart   bool
		restarted bool
		listening []int
		probe     docker.Probe
		want      []string
	}{
		{
			name: "no avx-512", exitCode: 132, output: "Illegal instruction",
			want: []string{"state exited", "exit code 132", "AVX-512", "Illegal instruction"},
		},
		{
			name: "restart backoff", exitCode: 1, output: crash, restart: true,
			want: []string{notReady, "state restarting", "exit code 1", crash},
		},
		{name: "log line", exitCode: -1, output: "banner\nworker registered", probe: docker.Probe{LogLine: "registered"}},
		{name: "missing log line", exitCode: -1, output: "banner", probe: docker.Probe{LogLine: "registered"}, want: []string{notReady, "banner"}},
		{name: "port", exitCode: -1, listening: []int{7000, 7001}, probe: docker.Probe{Ports: []int{7000, 7001}}},
		{name: "closed port", exitCode: -1, listening: []int{7000}, probe: docker.Probe{Ports: []int{7000, 7001}}, want: []string{notReady, "state running"}},
		{name: "stable", exitCode: -1, probe: docker.Probe{Stable: 10 * time.Millisecond}},
		{name: "restarted", exitCode: -1, restarted: true, probe: docker.Probe{Stable: 10 * time.Millisecond}, want: []string{notReady, "state running"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			host, daemon := newHost(t)
			daemon.OnRun(func(string, []string) (int, string) { return tc.exitCode, tc.output })
			daemon.Listening(tc.listening...)

			if tc.restarted {
				host = docker.New("user@node1", restartedDaemon{daemon})
			}

			worker := service(ziskWorker)
			if tc.restart {
				worker.HostConfig.RestartPolicy = container.RestartPolicy{Name: container.RestartPolicyOnFailure}
			}

			if _, err := host.Ensure(ctx, worker); err != nil {
				t.Fatal(err)
			}

			err := host.Wait(ctx, ziskWorker, tc.probe, 50*time.Millisecond)
			if len(tc.want) == 0 {
				if err != nil {
					t.Errorf("Wait = %v, want nil", err)
				}

				return
			}

			if err == nil {
				t.Fatalf("Wait = nil, want %q", tc.want)
			}

			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("Wait = %q, want %q in it", err, want)
				}
			}
		})
	}
}

// restartedDaemon reports a new start time on each inspect, as when the
// container restarts between two probes.
type restartedDaemon struct{ *dockertest.Daemon }

func (d restartedDaemon) ContainerInspect(ctx context.Context, id string) (container.InspectResponse, error) {
	inspect, err := d.Daemon.ContainerInspect(ctx, id)
	if err == nil {
		inspect.State.StartedAt = time.Now().Format(time.RFC3339Nano)
	}

	return inspect, err
}

func TestFacts(t *testing.T) {
	ctx := context.Background()
	host, daemon := newHost(t)
	daemon.OnRun(func(name string, cmd []string) (int, string) {
		inspect, err := daemon.ContainerInspect(ctx, name)
		if err != nil {
			t.Fatal(err)
		}

		var gpus []container.DeviceRequest

		output := "banner\ncpus=32\nnuma=1\nlistening=22,7001"

		if strings.Contains(cmd[2], "nvidia-smi") {
			gpus = []container.DeviceRequest{{Count: -1, Capabilities: [][]string{{"gpu"}}}}
			output += "\ngpus=0,1"
		}

		if !inspect.HostConfig.NetworkMode.IsHost() || !reflect.DeepEqual(inspect.HostConfig.DeviceRequests, gpus) {
			t.Errorf("the facts container has network %s and devices %v, want the host network and %v",
				inspect.HostConfig.NetworkMode, inspect.HostConfig.DeviceRequests, gpus)
		}

		return 0, output
	})

	for _, gpu := range []bool{true, false} {
		facts, err := host.Facts(ctx, "zisk:1.4.0", gpu)
		if err != nil {
			t.Fatal(err)
		}

		want := docker.Facts{CPUs: 32, NUMANodes: 1, Listening: map[int]bool{22: true, 7001: true}}
		if gpu {
			want.GPUs = []int{0, 1}
		}

		if !reflect.DeepEqual(facts, want) {
			t.Errorf("Facts with gpu %v = %+v, want %+v", gpu, facts, want)
		}
	}

	if got := daemon.Snapshot(); len(got) != 0 {
		t.Errorf("snapshot after Facts = %v, want empty", got)
	}

	daemon.FailAt(daemon.Calls() + 1)

	if _, err := host.Facts(ctx, "zisk:1.4.0", true); err == nil || !strings.Contains(err.Error(), "node1 cannot start a GPU container") {
		t.Errorf("Facts with a failing daemon = %v, want the GPU container error", err)
	}
}

func TestCheck(t *testing.T) {
	names := []string{ziskCoordinator, ziskWorker}
	allowed := func(daemon *dockertest.Daemon) {
		daemon.AddContainer(ziskCoordinator, map[string]string{docker.Label: ""}, true)
		daemon.AddContainer(dcgmSidecar, map[string]string{docker.Label: "sidecar"}, true)
		daemon.AddContainer("provoor-estimate-zisk", map[string]string{docker.Label: ""}, false)
		daemon.AddContainer("ere-server", map[string]string{docker.Label: "estimate"}, true)
		daemon.AddContainer("postgres", nil, true)
	}

	for _, tc := range []struct {
		name  string
		setup func(*dockertest.Daemon)
		want  string
	}{
		{name: "allowed", setup: func(*dockertest.Daemon) {}},
		{name: "unlabeled name", setup: func(d *dockertest.Daemon) { d.AddContainer(ziskWorker, nil, true) }, want: "without the provoor label"},
		{name: "other zkvm by old name", setup: func(d *dockertest.Daemon) {
			d.AddContainer("openvm-worker-0", map[string]string{docker.Label: ""}, true)
		}, want: "another cluster"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, daemon := newHost(t)
			allowed(daemon)
			tc.setup(daemon)

			_, err := host.Check(context.Background(), zisk, names)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("Check = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestHostName(t *testing.T) {
	for ssh, want := range map[string]string{
		"":                 "local",
		node1:              node1,
		"user@node1:2222":  node1,
		"ssh://user@node1": node1,
	} {
		if got := docker.HostName(ssh); got != want {
			t.Errorf("HostName(%q) = %q, want %q", ssh, got, want)
		}
	}
}

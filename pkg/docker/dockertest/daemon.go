// Package dockertest holds an in-memory Docker daemon for tests.
package dockertest

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"maps"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/api/types/system"
	"github.com/docker/docker/api/types/volume"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

var daemons atomic.Int64

var portPattern = regexp.MustCompile(`/dev/tcp/127\.0\.0\.1/(\d+)`)

// Daemon is an in-memory Docker daemon that implements docker.API.
type Daemon struct {
	mu         sync.Mutex
	id         string
	methods    []string
	failAt     int
	nextID     int
	containers map[string]*fakeContainer
	pulled     map[string]bool // false marks an image that RemoveImage made absent
	volumes    map[string]map[string]string
	execs      map[string]int
	listening  map[int]bool
	onRun      func(name string, cmd []string) (int, string)
}

type fakeContainer struct {
	id        string
	name      string
	config    *container.Config
	host      *container.HostConfig
	anonymous []string
	files     map[string][]byte
	stdin     []byte
	state     container.State
	log       []logLine
	stopped   chan struct{}
}

type logLine struct {
	at   time.Time
	text string
}

// New returns an empty Daemon.
func New() *Daemon {
	return &Daemon{
		id:         fmt.Sprintf("daemon-%d", daemons.Add(1)),
		containers: map[string]*fakeContainer{},
		pulled:     map[string]bool{},
		volumes:    map[string]map[string]string{},
		execs:      map[string]int{},
		listening:  map[int]bool{},
	}
}

// FailAt makes the call number n fail, counted from the first call. Zero fails no call.
func (d *Daemon) FailAt(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.failAt = n
}

// Calls returns the number of calls so far.
func (d *Daemon) Calls() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return len(d.methods)
}

// Methods returns the name of the docker.API method of each call so far.
func (d *Daemon) Methods() []string {
	d.mu.Lock()
	defer d.mu.Unlock()

	return slices.Clone(d.methods)
}

// AddContainer adds a container with labels, which runs when running is true.
func (d *Daemon) AddContainer(name string, labels map[string]string, running bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	c := d.newContainer(name, &container.Config{Labels: maps.Clone(labels)}, &container.HostConfig{})
	if running {
		c.state = container.State{Status: container.StateRunning, Running: true}
		c.stopped = make(chan struct{})
	} else {
		c.state = container.State{Status: container.StateExited}
	}
}

// RemoveImage makes the image ref absent until the next pull. Each other image is present.
func (d *Daemon) RemoveImage(ref string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.pulled[ref] = false
}

// AddVolume adds a volume with labels.
func (d *Daemon) AddVolume(name string, labels map[string]string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.volumes[name] = maps.Clone(labels)
}

// OnRun sets the run behavior of each container start. A negative exit code keeps the container running
// with the output in its log.
func (d *Daemon) OnRun(run func(name string, cmd []string) (exitCode int, output string)) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.onRun = run
}

// Created returns the specification and the files of the container name. It works inside OnRun.
func (d *Daemon) Created(name string) (*container.Config, *container.HostConfig, map[string][]byte, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	c, ok := d.containers[name]
	if !ok {
		return nil, nil, nil, false
	}

	return c.config, c.host, maps.Clone(c.files), true
}

// Stdin returns the bytes written to the stdin of the container name.
func (d *Daemon) Stdin(name string) []byte {
	d.mu.Lock()
	defer d.mu.Unlock()

	if c, ok := d.containers[name]; ok {
		return c.stdin
	}

	return nil
}

// Listening makes an exec exit 0 when each /dev/tcp port of its command listens.
func (d *Daemon) Listening(ports ...int) {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, port := range ports {
		d.listening[port] = true
	}
}

// Snapshot returns the labels of each container and volume under "container/<name>" and "volume/<name>".
func (d *Daemon) Snapshot() map[string]map[string]string {
	d.mu.Lock()
	defer d.mu.Unlock()

	snapshot := map[string]map[string]string{}
	for name, c := range d.containers {
		snapshot["container/"+name] = maps.Clone(c.config.Labels)
	}

	for name, labels := range d.volumes {
		snapshot["volume/"+name] = maps.Clone(labels)
	}

	return snapshot
}

func (d *Daemon) lock() (unlock func()) {
	d.mu.Lock()

	return d.mu.Unlock
}

// call fails as a real client fails on a done context.
func (d *Daemon) call(ctx context.Context, method string) error {
	d.methods = append(d.methods, method)
	if len(d.methods) == d.failAt {
		return fmt.Errorf("injected failure at call %d", d.failAt)
	}

	return ctx.Err()
}

func (d *Daemon) newContainer(name string, config *container.Config, host *container.HostConfig) *fakeContainer {
	d.nextID++
	c := &fakeContainer{id: fmt.Sprintf("%012x", d.nextID), name: name, config: config, host: host}
	d.containers[name] = c

	return c
}

// unlocked lets the callback call the daemon.
func (d *Daemon) unlocked(callback func()) {
	d.mu.Unlock()
	defer d.mu.Lock()

	callback()
}

func (d *Daemon) lookup(ctx context.Context, method, ref string) (*fakeContainer, error) {
	if err := d.call(ctx, method); err != nil {
		return nil, err
	}

	for _, c := range d.containers {
		if c.name == ref || c.id == ref {
			return c, nil
		}
	}

	return nil, fmt.Errorf("no such container %s: %w", ref, errdefs.ErrNotFound)
}

func (c *fakeContainer) stop(exitCode int) {
	if c.stopped != nil && c.state.Running {
		close(c.stopped)
	}

	c.state.Status, c.state.Running, c.state.Restarting, c.state.ExitCode = container.StateExited, false, false, exitCode
}

func labelsMatch(args filters.Args, labels map[string]string) bool {
	for _, filter := range args.Get("label") {
		key, value, hasValue := strings.Cut(filter, "=")

		got, ok := labels[key]
		if !ok || hasValue && got != value {
			return false
		}
	}

	return true
}

// Close implements docker.API.
func (d *Daemon) Close() error {
	defer d.lock()()

	return d.call(context.Background(), "Close")
}

// Info implements docker.API.
func (d *Daemon) Info(ctx context.Context) (system.Info, error) {
	defer d.lock()()

	return system.Info{ID: d.id}, d.call(ctx, "Info")
}

// ImagePull implements docker.API.
func (d *Daemon) ImagePull(ctx context.Context, ref string, _ image.PullOptions) (io.ReadCloser, error) {
	defer d.lock()()

	if err := d.call(ctx, "ImagePull"); err != nil {
		return nil, err
	}

	d.pulled[ref] = true

	return io.NopCloser(strings.NewReader(`{"status":"pulled"}`)), nil
}

// ImageInspect implements docker.API.
func (d *Daemon) ImageInspect(ctx context.Context, ref string, _ ...client.ImageInspectOption) (image.InspectResponse, error) {
	defer d.lock()()

	if err := d.call(ctx, "ImageInspect"); err != nil {
		return image.InspectResponse{}, err
	}

	pulled, known := d.pulled[ref]
	if known && !pulled {
		return image.InspectResponse{}, fmt.Errorf("no such image %s: %w", ref, errdefs.ErrNotFound)
	}

	inspect := image.InspectResponse{ID: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(ref)))}
	if pulled {
		repository, _, _ := strings.Cut(ref, ":")
		inspect.RepoDigests = []string{fmt.Sprintf("%s@sha256:%x", repository, sha256.Sum256([]byte("manifest "+ref)))}
	}

	return inspect, nil
}

// ContainerAttach implements docker.API.
func (d *Daemon) ContainerAttach(ctx context.Context, id string, _ container.AttachOptions) (types.HijackedResponse, error) {
	defer d.lock()()

	c, err := d.lookup(ctx, "ContainerAttach", id)
	if err != nil {
		return types.HijackedResponse{}, err
	}

	return types.NewHijackedResponse(&stdinConn{daemon: d, container: c}, ""), nil
}

type stdinConn struct {
	net.Conn
	daemon    *Daemon
	container *fakeContainer
	written   bytes.Buffer
}

func (s *stdinConn) Read([]byte) (int, error)    { return 0, io.EOF }
func (s *stdinConn) Write(p []byte) (int, error) { return s.written.Write(p) }
func (s *stdinConn) Close() error                { return nil }

func (s *stdinConn) CloseWrite() error {
	s.daemon.mu.Lock()
	defer s.daemon.mu.Unlock()

	s.container.stdin = s.written.Bytes()

	return nil
}

// ContainerCreate implements docker.API.
func (d *Daemon) ContainerCreate(ctx context.Context, config *container.Config, host *container.HostConfig, _ *network.NetworkingConfig, _ *ocispec.Platform, name string) (container.CreateResponse, error) {
	defer d.lock()()

	if err := d.call(ctx, "ContainerCreate"); err != nil {
		return container.CreateResponse{}, err
	}

	if _, ok := d.containers[name]; ok {
		return container.CreateResponse{}, fmt.Errorf("the name %s is in use: %w", name, errdefs.ErrConflict)
	}

	c := d.newContainer(name, config, host)
	c.state = container.State{Status: container.StateCreated}

	for _, m := range host.Mounts {
		if m.Type == mount.TypeVolume && m.Source == "" {
			anonymous := c.id + "-" + strconv.Itoa(len(c.anonymous))
			d.volumes[anonymous] = map[string]string{"com.docker.volume.anonymous": ""}
			c.anonymous = append(c.anonymous, anonymous)
		}
	}

	return container.CreateResponse{ID: c.id}, nil
}

// CopyToContainer implements docker.API.
func (d *Daemon) CopyToContainer(ctx context.Context, id, _ string, content io.Reader, _ container.CopyToContainerOptions) error {
	defer d.lock()()

	c, err := d.lookup(ctx, "CopyToContainer", id)
	if err != nil {
		return err
	}

	archive := tar.NewReader(content)
	for {
		header, err := archive.Next()
		if err == io.EOF {
			return nil
		}

		if err != nil {
			return err
		}

		data, err := io.ReadAll(archive)
		if err != nil {
			return err
		}

		if c.files == nil {
			c.files = map[string][]byte{}
		}

		c.files["/"+header.Name] = data
	}
}

// ContainerStart implements docker.API.
func (d *Daemon) ContainerStart(ctx context.Context, id string, _ container.StartOptions) error {
	defer d.lock()()

	c, err := d.lookup(ctx, "ContainerStart", id)
	if err != nil || c.state.Running {
		return err
	}

	exitCode, output := -1, ""

	if run := d.onRun; run != nil {
		d.unlocked(func() { exitCode, output = run(c.name, c.config.Cmd) })
	}

	now := time.Now()

	if output != "" {
		for line := range strings.Lines(output) {
			c.log = append(c.log, logLine{at: now, text: strings.TrimSuffix(line, "\n") + "\n"})
		}
	}

	c.stopped = make(chan struct{})

	c.state = container.State{Status: container.StateRunning, Running: true, StartedAt: now.Format(time.RFC3339Nano)}
	switch {
	case exitCode < 0:
	case exitCode != 0 && !c.host.RestartPolicy.IsNone():
		c.state.Status, c.state.Restarting, c.state.ExitCode = container.StateRestarting, true, exitCode
	default:
		c.stop(exitCode)
	}

	return nil
}

// ContainerStop implements docker.API.
func (d *Daemon) ContainerStop(ctx context.Context, id string, _ container.StopOptions) error {
	defer d.lock()()

	c, err := d.lookup(ctx, "ContainerStop", id)
	if err == nil && c.state.Running {
		c.stop(137)
	}

	return err
}

// ContainerRemove implements docker.API.
func (d *Daemon) ContainerRemove(ctx context.Context, id string, options container.RemoveOptions) error {
	defer d.lock()()

	c, err := d.lookup(ctx, "ContainerRemove", id)
	if err != nil {
		return err
	}

	if c.state.Running && !options.Force {
		return fmt.Errorf("container %s is running: %w", c.name, errdefs.ErrConflict)
	}

	c.stop(c.state.ExitCode)
	delete(d.containers, c.name)

	if options.RemoveVolumes {
		for _, anonymous := range c.anonymous {
			delete(d.volumes, anonymous)
		}
	}

	return nil
}

// ContainerInspect implements docker.API.
func (d *Daemon) ContainerInspect(ctx context.Context, id string) (container.InspectResponse, error) {
	defer d.lock()()

	c, err := d.lookup(ctx, "ContainerInspect", id)
	if err != nil {
		return container.InspectResponse{}, err
	}

	state := c.state

	return container.InspectResponse{
		ContainerJSONBase: &container.ContainerJSONBase{ID: c.id, Name: "/" + c.name, State: &state, HostConfig: c.host},
		Config:            c.config,
	}, nil
}

// ContainerList implements docker.API.
func (d *Daemon) ContainerList(ctx context.Context, options container.ListOptions) ([]container.Summary, error) {
	defer d.lock()()

	if err := d.call(ctx, "ContainerList"); err != nil {
		return nil, err
	}

	summaries := []container.Summary{}

	for _, c := range d.containers {
		if (options.All || c.state.Running) && labelsMatch(options.Filters, c.config.Labels) {
			summaries = append(summaries, container.Summary{
				ID: c.id, Names: []string{"/" + c.name}, Image: c.config.Image, Labels: maps.Clone(c.config.Labels), State: c.state.Status,
			})
		}
	}

	return summaries, nil
}

// ContainerLogs implements docker.API.
func (d *Daemon) ContainerLogs(ctx context.Context, id string, options container.LogsOptions) (io.ReadCloser, error) {
	defer d.lock()()

	c, err := d.lookup(ctx, "ContainerLogs", id)
	if err != nil {
		return nil, err
	}

	lines := c.log

	if options.Since != "" {
		since, err := time.Parse(time.RFC3339Nano, options.Since)
		if err != nil {
			return nil, err
		}

		lines = slices.DeleteFunc(slices.Clone(lines), func(line logLine) bool { return line.at.Before(since) })
	}

	if options.Tail != "" {
		tail, err := strconv.Atoi(options.Tail)
		if err != nil {
			return nil, err
		}

		lines = lines[max(0, len(lines)-tail):]
	}

	if !options.Follow || !c.state.Running {
		var buf bytes.Buffer

		_ = writeLines(stdcopy.NewStdWriter(&buf, stdcopy.Stdout), lines)

		return io.NopCloser(&buf), nil
	}

	reader, writer := io.Pipe()
	stopped := c.stopped

	go func() {
		if writeLines(stdcopy.NewStdWriter(writer, stdcopy.Stdout), lines) == nil {
			select {
			case <-stopped:
			case <-ctx.Done():
			}
		}

		_ = writer.Close()
	}()

	return reader, nil
}

func writeLines(w io.Writer, lines []logLine) error {
	for _, line := range lines {
		if _, err := io.WriteString(w, line.text); err != nil {
			return err
		}
	}

	return nil
}

// ContainerWait implements docker.API.
//
//nolint:gocritic // the results follow client.ContainerWait
func (d *Daemon) ContainerWait(ctx context.Context, id string, _ container.WaitCondition) (<-chan container.WaitResponse, <-chan error) {
	statusCh, errCh := make(chan container.WaitResponse, 1), make(chan error, 1)

	defer d.lock()()

	c, err := d.lookup(ctx, "ContainerWait", id)
	if err != nil {
		errCh <- err

		return statusCh, errCh
	}

	stopped := c.stopped

	go func() {
		select {
		case <-stopped:
			d.mu.Lock()
			defer d.mu.Unlock()

			statusCh <- container.WaitResponse{StatusCode: int64(c.state.ExitCode)}
		case <-ctx.Done():
			errCh <- ctx.Err()
		}
	}()

	return statusCh, errCh
}

// ContainerExecCreate implements docker.API.
//
//nolint:gocritic // the parameters follow client.ContainerExecCreate
func (d *Daemon) ContainerExecCreate(ctx context.Context, id string, options container.ExecOptions) (container.ExecCreateResponse, error) {
	defer d.lock()()

	c, err := d.lookup(ctx, "ContainerExecCreate", id)
	if err != nil {
		return container.ExecCreateResponse{}, err
	}

	if !c.state.Running || c.state.Restarting {
		return container.ExecCreateResponse{}, fmt.Errorf("container %s is not running: %w", c.name, errdefs.ErrConflict)
	}

	exitCode := 0

	for _, match := range portPattern.FindAllStringSubmatch(strings.Join(options.Cmd, " "), -1) {
		if port, _ := strconv.Atoi(match[1]); !d.listening[port] {
			exitCode = 1
		}
	}

	d.nextID++
	execID := fmt.Sprintf("exec-%d", d.nextID)
	d.execs[execID] = exitCode

	return container.ExecCreateResponse{ID: execID}, nil
}

// ContainerExecStart implements docker.API.
func (d *Daemon) ContainerExecStart(ctx context.Context, execID string, _ container.ExecStartOptions) error {
	_, err := d.exec(ctx, "ContainerExecStart", execID)

	return err
}

// ContainerExecInspect implements docker.API.
func (d *Daemon) ContainerExecInspect(ctx context.Context, execID string) (container.ExecInspect, error) {
	return d.exec(ctx, "ContainerExecInspect", execID)
}

func (d *Daemon) exec(ctx context.Context, method, execID string) (container.ExecInspect, error) {
	defer d.lock()()

	if err := d.call(ctx, method); err != nil {
		return container.ExecInspect{}, err
	}

	exitCode, ok := d.execs[execID]
	if !ok {
		return container.ExecInspect{}, fmt.Errorf("no such exec %s: %w", execID, errdefs.ErrNotFound)
	}

	return container.ExecInspect{ExecID: execID, ExitCode: exitCode}, nil
}

// VolumeCreate implements docker.API.
func (d *Daemon) VolumeCreate(ctx context.Context, options volume.CreateOptions) (volume.Volume, error) {
	defer d.lock()()

	if err := d.call(ctx, "VolumeCreate"); err != nil {
		return volume.Volume{}, err
	}

	if _, ok := d.volumes[options.Name]; !ok {
		d.volumes[options.Name] = maps.Clone(options.Labels)
	}

	return volume.Volume{Name: options.Name, Labels: maps.Clone(d.volumes[options.Name])}, nil
}

// VolumeInspect implements docker.API.
func (d *Daemon) VolumeInspect(ctx context.Context, name string) (volume.Volume, error) {
	defer d.lock()()

	if err := d.call(ctx, "VolumeInspect"); err != nil {
		return volume.Volume{}, err
	}

	labels, ok := d.volumes[name]
	if !ok {
		return volume.Volume{}, fmt.Errorf("no such volume %s: %w", name, errdefs.ErrNotFound)
	}

	return volume.Volume{Name: name, Labels: maps.Clone(labels)}, nil
}

// VolumeList implements docker.API.
func (d *Daemon) VolumeList(ctx context.Context, options volume.ListOptions) (volume.ListResponse, error) {
	defer d.lock()()

	if err := d.call(ctx, "VolumeList"); err != nil {
		return volume.ListResponse{}, err
	}

	list := volume.ListResponse{Volumes: []*volume.Volume{}}

	for name, labels := range d.volumes {
		if labelsMatch(options.Filters, labels) {
			list.Volumes = append(list.Volumes, &volume.Volume{Name: name, Labels: maps.Clone(labels)})
		}
	}

	return list, nil
}

// VolumeRemove implements docker.API.
func (d *Daemon) VolumeRemove(ctx context.Context, name string, _ bool) error {
	defer d.lock()()

	if err := d.call(ctx, "VolumeRemove"); err != nil {
		return err
	}

	if _, ok := d.volumes[name]; !ok {
		return fmt.Errorf("no such volume %s: %w", name, errdefs.ErrNotFound)
	}

	delete(d.volumes, name)

	return nil
}

package docker

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/pkg/stdcopy"
)

// ErrSpecChanged is the error of Ensure on a running container of another specification.
var ErrSpecChanged = errors.New("the container runs with another specification")

const (
	portPollInterval       = 3 * time.Second
	logPollInterval        = 5 * time.Second
	execPollInterval       = 200 * time.Millisecond
	failureLogLines        = "20"
	exitIllegalInstruction = 132
)

// Container is the specification of one container. Each field feeds the specification hash.
type Container struct {
	Name       string
	Role       Role
	Config     *container.Config
	HostConfig *container.HostConfig
	Files      map[string][]byte // copied into the container before the start
	Stdin      []byte            // written to the stdin of the container after the start, then closed
}

// Probe tells Wait when a container is ready. The first field that is set applies.
type Probe struct {
	Ports   []int         // each port accepts a connection inside the container
	LogLine string        // or the log since the container start holds this text
	Stable  time.Duration // or the container runs this long without a restart
}

// State is the state of a container against its specification.
type State int

const (
	Absent  State = iota // Ensure creates it
	Kept                 // it runs with the same specification
	Changed              // it runs with another specification
	Stale                // it is stopped or in restart backoff, Ensure replaces it
)

// State returns the state of the container of c. It refuses a container of the same name that the role of
// c does not own.
func (h *Host) State(ctx context.Context, c *Container) (State, error) {
	state, _, err := h.state(ctx, c)

	return state, err
}

// Ensure creates and starts the container of c unless it runs with the same specification. It returns
// ErrSpecChanged for a running container of another specification, and true once the create succeeds.
//
//nolint:gocritic // callers outside this package pass a literal specification, a copy is cheap next to a daemon call
func (h *Host) Ensure(ctx context.Context, c Container) (bool, error) {
	state, hash, err := h.state(ctx, &c)
	switch {
	case err != nil:
		return false, err
	case state == Changed:
		return false, fmt.Errorf("%s on %s: %w", c.Name, HostName(h.SSH), ErrSpecChanged)
	case state == Kept:
		return false, nil
	case state == Stale:
		if err := h.Remove(ctx, c.Name); err != nil {
			return false, err
		}
	}

	h.mu.Lock()
	h.containers = append(h.containers, c.Name)
	h.mu.Unlock()

	return h.start(ctx, &c, map[string]string{Label: string(c.Role), SpecLabel: hash})
}

func (h *Host) state(ctx context.Context, c *Container) (State, string, error) {
	hash, err := h.specHash(ctx, c)
	if err != nil {
		return Absent, "", err
	}

	inspect, err := h.api.ContainerInspect(ctx, c.Name)
	switch {
	case errdefs.IsNotFound(err):
		return Absent, hash, nil
	case err != nil:
		return Absent, "", fmt.Errorf("inspecting %s on %s: %w", c.Name, HostName(h.SSH), err)
	case !Owns(c.Role, inspect.Config.Labels, c.Name):
		return Absent, "", h.refuse("container", c.Name, inspect.Config.Labels)
	// Docker reports a container in restart backoff as running.
	case !inspect.State.Running || inspect.State.Restarting:
		return Stale, hash, nil
	case inspect.Config.Labels[SpecLabel] != hash:
		return Changed, hash, nil
	}

	return Kept, hash, nil
}

// Run runs the container of c to its end and copies its output to out. It removes the container before the
// start and after the end, also on a cancel. No write to out outlives the call.
func (h *Host) Run(ctx context.Context, c *Container, out io.Writer) (err error) {
	err = h.Remove(ctx, c.Name)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, h.cleanup(ctx, c.Name)) }()

	_, err = h.start(ctx, c, map[string]string{Label: string(c.Role)})
	if err != nil {
		return err
	}

	logs, err := h.api.ContainerLogs(ctx, c.Name, container.LogsOptions{ShowStdout: true, ShowStderr: true, Follow: true})
	if err != nil {
		return fmt.Errorf("reading the log of %s on %s: %w", c.Name, HostName(h.SSH), err)
	}

	streamed := make(chan struct{})
	go func() {
		defer close(streamed)

		_, _ = stdcopy.StdCopy(out, out, logs)
	}()
	// Closing the stream unblocks the copier.
	defer func() {
		_ = logs.Close()

		<-streamed
	}()

	statusCh, errCh := h.api.ContainerWait(ctx, c.Name, container.WaitConditionNotRunning)
	select {
	case status := <-statusCh:
		<-streamed

		if status.StatusCode != 0 {
			return fmt.Errorf("%s on %s exited with code %d", c.Name, HostName(h.SSH), status.StatusCode)
		}

		return nil
	case err := <-errCh:
		return fmt.Errorf("waiting for %s on %s: %w", c.Name, HostName(h.SSH), err)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Wait waits up to timeout for the probe of the container name. Its error holds the state, the exit code, and
// the log tail of the container.
func (h *Host) Wait(ctx context.Context, name string, probe Probe, timeout time.Duration) error {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	interval := logPollInterval

	switch {
	case len(probe.Ports) > 0:
		interval = portPollInterval
	case probe.Stable > 0:
		interval = probe.Stable
	}

	started := ""
	for {
		ready, err := h.ready(waitCtx, name, probe, &started)
		if ready || err != nil && waitCtx.Err() == nil {
			return err
		}

		if sleep(waitCtx, interval) != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			return h.failure(ctx, name, "is not ready after "+timeout.String())
		}
	}
}

// CheckRunning returns the failure of the container name when it is not running.
func (h *Host) CheckRunning(ctx context.Context, name string) error {
	inspect, err := h.api.ContainerInspect(ctx, name)
	if err != nil {
		return fmt.Errorf("inspecting %s on %s: %w", name, HostName(h.SSH), err)
	}

	if !inspect.State.Running {
		return h.failure(ctx, name, "exited before it was ready")
	}

	return nil
}

// Remove stops and removes a labeled container with its anonymous volumes. An absent container is no error,
// and a container without the label is refused.
func (h *Host) Remove(ctx context.Context, name string) error {
	inspect, err := h.api.ContainerInspect(ctx, name)
	if errdefs.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("inspecting %s on %s: %w", name, HostName(h.SSH), err)
	}

	if _, ok := inspect.Config.Labels[Label]; !ok {
		return h.refuse("container", name, inspect.Config.Labels)
	}

	if err := h.api.ContainerStop(ctx, name, container.StopOptions{}); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("stopping %s on %s: %w", name, HostName(h.SSH), err)
	}

	if err := h.api.ContainerRemove(ctx, name, container.RemoveOptions{RemoveVolumes: true}); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("removing %s on %s: %w", name, HostName(h.SSH), err)
	}

	return nil
}

// Logs copies the stdout and the stderr of the container name to w.
func (h *Host) Logs(ctx context.Context, name string, options container.LogsOptions, w io.Writer) error {
	options.ShowStdout, options.ShowStderr = true, true

	logs, err := h.api.ContainerLogs(ctx, name, options)
	if err != nil {
		return fmt.Errorf("reading the log of %s on %s: %w", name, HostName(h.SSH), err)
	}

	defer func() { _ = logs.Close() }()

	if _, err := stdcopy.StdCopy(w, w, logs); err != nil {
		return fmt.Errorf("reading the log of %s on %s: %w", name, HostName(h.SSH), err)
	}

	return nil
}

func (h *Host) specHash(ctx context.Context, c *Container) (string, error) {
	img, err := h.api.ImageInspect(ctx, c.Config.Image)
	if err != nil {
		return "", fmt.Errorf("inspecting image %s on %s: %w", c.Config.Image, HostName(h.SSH), err)
	}
	// json.Marshal sorts the keys of Files.
	spec, err := json.Marshal(struct {
		Config     *container.Config
		HostConfig *container.HostConfig
		Files      map[string][]byte
		Image      string
		Stdin      []byte `json:",omitempty"` //nolint:tagliatelle // the key feeds the specification hash of each running cluster
	}{c.Config, c.HostConfig, c.Files, img.ID, c.Stdin})
	if err != nil {
		return "", fmt.Errorf("encoding the specification of %s: %w", c.Name, err)
	}

	sum := sha256.Sum256(spec)

	return hex.EncodeToString(sum[:]), nil
}

// start returns true once the create succeeds, also when a later step fails.
func (h *Host) start(ctx context.Context, c *Container, labels map[string]string) (bool, error) {
	for _, m := range c.HostConfig.Mounts {
		if m.Type == mount.TypeVolume && m.Source != "" {
			if err := h.EnsureVolume(ctx, c.Role, m.Source); err != nil {
				return false, err
			}
		}
	}

	config := *c.Config

	config.Labels = maps.Clone(c.Config.Labels)
	if config.Labels == nil {
		config.Labels = map[string]string{}
	}

	maps.Copy(config.Labels, labels)

	if c.Stdin != nil {
		config.AttachStdin, config.OpenStdin, config.StdinOnce = true, true, true
	}

	response, err := h.api.ContainerCreate(ctx, &config, c.HostConfig, nil, nil, c.Name)
	if err != nil {
		return false, fmt.Errorf("creating %s on %s: %w", c.Name, HostName(h.SSH), err)
	}

	for path, data := range c.Files {
		if err := h.copyFile(ctx, response.ID, path, data); err != nil {
			return true, fmt.Errorf("copying %s into %s on %s: %w", path, c.Name, HostName(h.SSH), err)
		}
	}

	if c.Stdin == nil {
		if err := h.api.ContainerStart(ctx, response.ID, container.StartOptions{}); err != nil {
			return true, fmt.Errorf("starting %s on %s: %w", c.Name, HostName(h.SSH), err)
		}

		return true, nil
	}

	return true, h.startWithStdin(ctx, c, response.ID)
}

// The attach goes before the start, so the stdin reaches the first read.
func (h *Host) startWithStdin(ctx context.Context, c *Container, containerID string) error {
	attached, err := h.api.ContainerAttach(ctx, containerID, container.AttachOptions{Stream: true, Stdin: true})
	if err != nil {
		return fmt.Errorf("attaching to %s on %s: %w", c.Name, HostName(h.SSH), err)
	}
	// A close right after CloseWrite can cut the stdin short, so the daemon ends the connection.
	go func() {
		_, _ = io.Copy(io.Discard, attached.Reader)
		attached.Close()
	}()

	if err := h.api.ContainerStart(ctx, containerID, container.StartOptions{}); err != nil {
		return fmt.Errorf("starting %s on %s: %w", c.Name, HostName(h.SSH), err)
	}

	if _, err := attached.Conn.Write(c.Stdin); err != nil {
		return fmt.Errorf("writing the stdin of %s on %s: %w", c.Name, HostName(h.SSH), err)
	}

	if err := attached.CloseWrite(); err != nil {
		return fmt.Errorf("closing the stdin of %s on %s: %w", c.Name, HostName(h.SSH), err)
	}

	return nil
}

// The full path as the entry name creates the parent directories that the image lacks.
func (h *Host) copyFile(ctx context.Context, containerID, path string, data []byte) error {
	var buf bytes.Buffer

	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: strings.TrimPrefix(path, "/"), Mode: 0o644, Size: int64(len(data))}); err != nil {
		return err
	}

	if _, err := tw.Write(data); err != nil {
		return err
	}

	if err := tw.Close(); err != nil {
		return err
	}

	return h.api.CopyToContainer(ctx, containerID, "/", &buf, container.CopyToContainerOptions{})
}

// A published port can answer while the container is down, so the port probe runs inside it.
func (h *Host) ready(ctx context.Context, name string, probe Probe, started *string) (bool, error) {
	inspect, err := h.api.ContainerInspect(ctx, name)
	switch {
	case err != nil:
		return false, fmt.Errorf("inspecting %s on %s: %w", name, HostName(h.SSH), err)
	case !inspect.State.Running:
		return false, h.failure(ctx, name, "exited before it was ready")
	case inspect.State.Restarting:
		return false, nil
	// The daemon clock can differ from the local one, so the probe compares two daemon start times.
	case probe.Stable > 0:
		stable := inspect.State.StartedAt == *started
		*started = inspect.State.StartedAt

		return stable, nil
	case len(probe.Ports) > 0:
		dials := make([]string, len(probe.Ports))
		for i, port := range probe.Ports {
			dials[i] = fmt.Sprintf("(echo > /dev/tcp/127.0.0.1/%d)", port)
		}

		return h.execSucceeds(ctx, name, []string{"bash", "-c", strings.Join(dials, " && ")})
	}
	// Reading since this start never replays a line from before a restart.
	logs, err := h.logs(ctx, name, container.LogsOptions{Since: inspect.State.StartedAt})

	return strings.Contains(logs, probe.LogLine), err
}

func (h *Host) execSucceeds(ctx context.Context, name string, cmd []string) (bool, error) {
	exec, err := h.api.ContainerExecCreate(ctx, name, container.ExecOptions{Cmd: cmd})
	if err != nil {
		return false, fmt.Errorf("probing the ports of %s on %s: %w", name, HostName(h.SSH), err)
	}

	if err := h.api.ContainerExecStart(ctx, exec.ID, container.ExecStartOptions{}); err != nil {
		return false, fmt.Errorf("probing the ports of %s on %s: %w", name, HostName(h.SSH), err)
	}

	for {
		inspect, err := h.api.ContainerExecInspect(ctx, exec.ID)
		if err != nil {
			return false, fmt.Errorf("probing the ports of %s on %s: %w", name, HostName(h.SSH), err)
		}

		if !inspect.Running {
			return inspect.ExitCode == 0, nil
		}

		if err := sleep(ctx, execPollInterval); err != nil {
			return false, err
		}
	}
}

func (h *Host) failure(ctx context.Context, name, reason string) error {
	ctx, cancel := context.WithTimeout(ctx, cleanupTimeout)
	defer cancel()

	inspect, err := h.api.ContainerInspect(ctx, name)
	if err != nil {
		return fmt.Errorf("%s on %s %s: %w", name, HostName(h.SSH), reason, err)
	}

	text := fmt.Sprintf("%s on %s %s, state %s, exit code %d", name, HostName(h.SSH), reason, inspect.State.Status, inspect.State.ExitCode)
	if inspect.State.ExitCode == exitIllegalInstruction {
		text += ", the CPU has no AVX-512, which the published ZisK image needs"
	}

	logs, err := h.logs(ctx, name, container.LogsOptions{Tail: failureLogLines})
	if err != nil {
		return fmt.Errorf("%s: %w", text, err)
	}

	return errors.New(text + "\n" + strings.TrimRight(logs, "\n"))
}

func (h *Host) logs(ctx context.Context, name string, options container.LogsOptions) (string, error) {
	var buf bytes.Buffer

	err := h.Logs(ctx, name, options, &buf)

	return buf.String(), err
}

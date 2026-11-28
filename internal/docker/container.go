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

var ErrSpecChanged = errors.New("the container runs with another specification")

const (
	portPollInterval = 3 * time.Second
	logPollInterval  = 5 * time.Second
)

type Container struct {
	Name       string
	Role       Role
	Config     *container.Config
	HostConfig *container.HostConfig
	Files      map[string][]byte // copied into the container before the start
	Stdin      []byte            // written to the stdin of the container after the start, then closed
}

type Probe struct {
	Ports   []int         // each port accepts a connection inside the container
	LogLine string        // or the log since the container start holds this text
	Stable  time.Duration // or the container runs this long without a restart
}

type State int

const (
	Absent  State = iota // Ensure creates it
	Kept                 // it runs with the same specification
	Changed              // it runs with another specification
	Stale                // it is stopped or in restart backoff, Ensure replaces it
)

func (h *Host) State(ctx context.Context, c Container) (State, error) {
	state, _, err := h.state(ctx, c)
	return state, err
}

func (h *Host) Ensure(ctx context.Context, c Container) (created bool, err error) {
	state, hash, err := h.state(ctx, c)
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
	return h.start(ctx, c, map[string]string{Label: string(c.Role), SpecLabel: hash})
}

func (h *Host) state(ctx context.Context, c Container) (state State, hash string, err error) {
	if hash, err = h.specHash(ctx, c); err != nil {
		return Absent, "", err
	}
	inspect, err := h.api.ContainerInspect(ctx, c.Name)
	switch {
	case errdefs.IsNotFound(err):
		return Absent, hash, nil
	case err != nil:
		return Absent, "", err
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

func (h *Host) Run(ctx context.Context, c Container, out io.Writer) (err error) {
	if err := h.Remove(ctx, c.Name); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, h.cleanup(ctx, c.Name)) }()
	if _, err := h.start(ctx, c, map[string]string{Label: string(c.Role)}); err != nil {
		return err
	}
	logs, err := h.api.ContainerLogs(ctx, c.Name, container.LogsOptions{ShowStdout: true, ShowStderr: true, Follow: true})
	if err != nil {
		return err
	}
	streamed := make(chan struct{})
	go func() {
		defer close(streamed)
		_, _ = stdcopy.StdCopy(out, out, logs)
	}()
	// Closing the stream unblocks the copier, so no write to out outlives this call.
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
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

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

func (h *Host) CheckRunning(ctx context.Context, name string) error {
	inspect, err := h.api.ContainerInspect(ctx, name)
	if err != nil {
		return err
	}
	if !inspect.State.Running {
		return h.failure(ctx, name, "exited before it was ready")
	}
	return nil
}

func (h *Host) Remove(ctx context.Context, name string) error {
	inspect, err := h.api.ContainerInspect(ctx, name)
	if errdefs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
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

func (h *Host) specHash(ctx context.Context, c Container) (string, error) {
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
		Stdin      []byte `json:",omitempty"`
	}{c.Config, c.HostConfig, c.Files, img.ID, c.Stdin})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(spec)
	return hex.EncodeToString(sum[:]), nil
}

// created is true once the create succeeds, also when a later step fails.
func (h *Host) start(ctx context.Context, c Container, labels map[string]string) (created bool, err error) {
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
func (h *Host) startWithStdin(ctx context.Context, c Container, containerID string) error {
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
		return false, err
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
		return false, err
	}
	if err := h.api.ContainerExecStart(ctx, exec.ID, container.ExecStartOptions{}); err != nil {
		return false, err
	}
	for {
		inspect, err := h.api.ContainerExecInspect(ctx, exec.ID)
		if err != nil {
			return false, err
		}
		if !inspect.Running {
			return inspect.ExitCode == 0, nil
		}
		if err := sleep(ctx, 200*time.Millisecond); err != nil {
			return false, err
		}
	}
}

func (h *Host) failure(ctx context.Context, name, reason string) error {
	inspect, err := h.api.ContainerInspect(ctx, name)
	if err != nil {
		return fmt.Errorf("%s on %s %s: %w", name, HostName(h.SSH), reason, err)
	}
	text := fmt.Sprintf("%s on %s %s, state %s, exit code %d", name, HostName(h.SSH), reason, inspect.State.Status, inspect.State.ExitCode)
	if inspect.State.ExitCode == 132 {
		text += ", the CPU has no AVX-512, which the published ZisK image needs"
	}
	logs, err := h.logs(ctx, name, container.LogsOptions{Tail: "20"})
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

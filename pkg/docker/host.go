// Package docker manages the provoor containers and volumes, selected only by the provoor label.
package docker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/cli/cli/connhelper"
	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/api/types/system"
	"github.com/docker/docker/api/types/volume"
	"github.com/docker/docker/client"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	// Label marks each container and volume that provoor creates. Its value is the Role.
	Label = "provoor"
	// SpecLabel holds the hash of the container specification and the image id.
	SpecLabel = "provoor.spec"
)

// Role is the value of Label. A zkVM name is the role of its cluster.
type Role string

const (
	// Sidecar is the role of the telemetry exporters, which each cluster on a host shares.
	Sidecar Role = "sidecar"
	// Estimate is the role of the local ere-server containers of estimate and profile.
	Estimate Role = "estimate"
)

// cleanupTimeout bounds each removal after a failure or a cancel.
const cleanupTimeout = 30 * time.Second

// Owns reports whether a resource with these labels and this name belongs to role.
// A label with an empty value is from an older version and matches by the name prefix.
func Owns(role Role, labels map[string]string, name string) bool {
	value, ok := labels[Label]
	switch {
	case !ok:
		return false
	case value == "":
		return strings.HasPrefix(name, string(role)+"-") || strings.HasPrefix(name, "provoor-dcgm-") || strings.HasPrefix(name, "provoor-node-")
	}

	return value == string(role) || value == string(Sidecar)
}

// OtherCluster reports whether a resource with these labels and this name belongs to the cluster of
// another role. A sidecar or an estimate container belongs to no cluster.
func OtherCluster(role Role, labels map[string]string, name string) bool {
	value, ok := labels[Label]
	switch {
	case !ok:
		return false
	case value == "":
		return !Owns(role, labels, name) && !strings.HasPrefix(name, "provoor-estimate-")
	}

	return value != string(role) && value != string(Sidecar) && value != string(Estimate)
}

// API is the part of the Docker client that a Host uses, so a test can fake the daemon.
type API interface {
	Close() error
	Info(ctx context.Context) (system.Info, error)
	ImagePull(ctx context.Context, ref string, options image.PullOptions) (io.ReadCloser, error)
	ImageInspect(ctx context.Context, imageID string, options ...client.ImageInspectOption) (image.InspectResponse, error)
	ContainerAttach(ctx context.Context, containerID string, options container.AttachOptions) (types.HijackedResponse, error)
	ContainerCreate(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error)
	CopyToContainer(ctx context.Context, containerID, dstPath string, content io.Reader, options container.CopyToContainerOptions) error
	ContainerStart(ctx context.Context, containerID string, options container.StartOptions) error
	ContainerStop(ctx context.Context, containerID string, options container.StopOptions) error
	ContainerRemove(ctx context.Context, containerID string, options container.RemoveOptions) error
	ContainerInspect(ctx context.Context, containerID string) (container.InspectResponse, error)
	ContainerList(ctx context.Context, options container.ListOptions) ([]container.Summary, error)
	ContainerLogs(ctx context.Context, containerID string, options container.LogsOptions) (io.ReadCloser, error)
	ContainerWait(ctx context.Context, containerID string, condition container.WaitCondition) (<-chan container.WaitResponse, <-chan error)
	ContainerExecCreate(ctx context.Context, containerID string, options container.ExecOptions) (container.ExecCreateResponse, error)
	ContainerExecStart(ctx context.Context, execID string, options container.ExecStartOptions) error
	ContainerExecInspect(ctx context.Context, execID string) (container.ExecInspect, error)
	VolumeCreate(ctx context.Context, options volume.CreateOptions) (volume.Volume, error)
	VolumeInspect(ctx context.Context, volumeID string) (volume.Volume, error)
	VolumeList(ctx context.Context, options volume.ListOptions) (volume.ListResponse, error)
	VolumeRemove(ctx context.Context, volumeID string, force bool) error
}

var _ API = (*client.Client)(nil)

// Host is one Docker daemon. It records each container that Ensure creates, so Rollback can remove them.
type Host struct {
	// Empty means the local daemon.
	SSH string

	api        API
	mu         sync.Mutex
	containers []string
}

// Facts describes a host as a container on the host network sees it.
type Facts struct {
	CPUs, NUMANodes int
	// Empty unless Facts requested the GPUs.
	GPUs      []int
	Listening map[int]bool
}

// The image can print a banner before the lines of factsScript.
const factsScript = `echo cpus=$(nproc)
numa=$(ls -d /sys/devices/system/node/node[0-9]* 2>/dev/null | wc -l)
echo numa=$(( numa > 0 ? numa : 1 ))
echo listening=$(awk 'FNR > 1 && $4 == "0A" { split($2, address, ":"); print address[2] }' /proc/net/tcp /proc/net/tcp6 | while read -r port; do echo $((16#$port)); done | sort -un | paste -sd, -)`

const gpusScript = `
echo gpus=$(nvidia-smi --query-gpu=index --format=csv,noheader | paste -sd, -)`

// Dial connects to the daemon of an SSH destination and pings it. An empty ssh dials the local daemon.
// It runs the local ssh binary, so the SSH configuration, agent, and proxies of the user apply.
func Dial(ctx context.Context, ssh string) (*Host, error) {
	url := ssh
	if url != "" && !strings.Contains(url, "://") {
		url = "ssh://" + url
	}

	options := []client.Opt{client.WithAPIVersionNegotiation()}

	switch {
	case url == "":
		options = append(options, client.FromEnv)
	case strings.HasPrefix(url, "ssh://"):
		helper, err := connhelper.GetConnectionHelper(url)
		if err != nil {
			return nil, fmt.Errorf("ssh destination %q: %w", ssh, err)
		}

		options = append(options, client.WithHost(helper.Host), client.WithDialContext(helper.Dialer))
	default:
		options = append(options, client.WithHost(url))
	}

	cli, err := client.NewClientWithOpts(options...)
	if err != nil {
		return nil, fmt.Errorf("creating docker client for %q: %w", ssh, err)
	}

	if _, err := cli.Ping(ctx); err != nil {
		_ = cli.Close()

		if ssh == "" {
			return nil, fmt.Errorf("docker daemon on local is unreachable, check that docker info works: %w", err)
		}

		return nil, fmt.Errorf("docker daemon on %s is unreachable, check the ssh destination %q and the docker access of its user: %w", HostName(ssh), ssh, err)
	}

	return New(ssh, cli), nil
}

// New returns a Host on an existing client, such as a fake daemon of a test.
func New(ssh string, api API) *Host {
	return &Host{SSH: ssh, api: api}
}

// HostName returns the host part of an SSH destination, or "local" for the local daemon.
func HostName(ssh string) string {
	if ssh == "" {
		return "local"
	}

	host := strings.TrimPrefix(ssh, "ssh://")
	if at := strings.LastIndex(host, "@"); at >= 0 {
		host = host[at+1:]
	}

	if colon := strings.LastIndex(host, ":"); colon >= 0 {
		host = host[:colon]
	}

	return host
}

// Close closes the connection to the daemon.
func (h *Host) Close() error {
	return h.api.Close()
}

// DaemonID returns the id of the daemon, which tells whether two destinations reach one daemon.
func (h *Host) DaemonID(ctx context.Context) (string, error) {
	info, err := h.api.Info(ctx)
	if err != nil {
		return "", fmt.Errorf("reading the docker info of %s: %w", HostName(h.SSH), err)
	}

	return info.ID, nil
}

// Pull pulls the image and waits for the end of the pull.
func (h *Host) Pull(ctx context.Context, ref string) error {
	reader, err := h.api.ImagePull(ctx, ref, image.PullOptions{})
	if err != nil {
		return fmt.Errorf("pulling %s on %s: %w", ref, HostName(h.SSH), err)
	}
	defer func() { _ = reader.Close() }()

	if _, err := io.Copy(io.Discard, reader); err != nil {
		return fmt.Errorf("pulling %s on %s: %w", ref, HostName(h.SSH), err)
	}

	return nil
}

// ImageDigest returns the repository digest of the image, or its id for a local image.
// It matches GetImageDigest of benchmarkoor.
func (h *Host) ImageDigest(ctx context.Context, ref string) (string, error) {
	inspect, err := h.api.ImageInspect(ctx, ref)
	if err != nil {
		return "", fmt.Errorf("inspecting image %s on %s: %w", ref, HostName(h.SSH), err)
	}

	if len(inspect.RepoDigests) == 0 {
		return inspect.ID, nil
	}

	_, digest, _ := strings.Cut(inspect.RepoDigests[0], "@")

	return digest, nil
}

// Facts runs a short container of imageRef on the host network and reads the facts of the host.
// With gpu, the container requests each GPU and reports the device indexes.
func (h *Host) Facts(ctx context.Context, imageRef string, gpu bool) (Facts, error) {
	var out bytes.Buffer

	probe := Container{
		Name:       "provoor-facts",
		Role:       Sidecar,
		Config:     &container.Config{Image: imageRef, Cmd: []string{"bash", "-c", factsScript}},
		HostConfig: &container.HostConfig{NetworkMode: network.NetworkHost},
	}

	failure := "host %s cannot start a container: %w"
	if gpu {
		failure = "host %s cannot start a GPU container, check the NVIDIA driver and the NVIDIA Container Toolkit: %w"
		probe.Config.Cmd[2] += gpusScript
		probe.HostConfig.DeviceRequests = []container.DeviceRequest{{Count: -1, Capabilities: [][]string{{"gpu"}}}}
	}

	if err := h.Run(ctx, &probe, &out); ctx.Err() != nil {
		return Facts{}, ctx.Err()
	} else if err != nil {
		return Facts{}, fmt.Errorf(failure, HostName(h.SSH), err)
	}

	facts := Facts{Listening: map[int]bool{}}

	for line := range strings.Lines(out.String()) {
		key, value, _ := strings.Cut(strings.TrimSpace(line), "=")

		var err error

		switch key {
		case "cpus":
			facts.CPUs, err = strconv.Atoi(value)
		case "numa":
			facts.NUMANodes, err = strconv.Atoi(value)
		case "gpus":
			facts.GPUs, err = parseInts(value)
		case "listening":
			var ports []int

			ports, err = parseInts(value)
			for _, port := range ports {
				facts.Listening[port] = true
			}
		}

		if err != nil {
			return Facts{}, fmt.Errorf("reading the facts of %s: %w", HostName(h.SSH), err)
		}
	}

	return facts, nil
}

func parseInts(list string) ([]int, error) {
	var values []int

	for field := range strings.SplitSeq(list, ",") {
		if field == "" {
			continue
		}

		value, err := strconv.Atoi(field)
		if err != nil {
			return nil, err
		}

		values = append(values, value)
	}

	return values, nil
}

// Check refuses a container of another cluster and a container without the label that has one of
// names. It returns each of names that role owns and that is stopped or in restart backoff.
func (h *Host) Check(ctx context.Context, role Role, names []string) ([]string, error) {
	summaries, err := h.api.ContainerList(ctx, container.ListOptions{All: true})
	if err != nil {
		return nil, fmt.Errorf("listing containers on %s: %w", HostName(h.SSH), err)
	}

	var stale []string

	for i := range summaries {
		summary := &summaries[i]
		name := strings.TrimPrefix(summary.Names[0], "/")

		_, labeled := summary.Labels[Label]
		switch {
		case !labeled && slices.Contains(names, name) || OtherCluster(role, summary.Labels, name):
			return nil, h.refuse("container", name, summary.Labels)
		case slices.Contains(names, name) && Owns(role, summary.Labels, name) && summary.State != container.StateRunning && summary.State != container.StatePaused:
			stale = append(stale, name)
		}
	}

	return stale, nil
}

// Containers lists the labeled containers that role owns, or each labeled container for an empty role,
// sorted by name. The name filter of Docker matches a substring, so the selection never uses it.
func (h *Host) Containers(ctx context.Context, role Role, all bool) ([]container.Summary, error) {
	summaries, err := h.api.ContainerList(ctx, container.ListOptions{All: all, Filters: filters.NewArgs(filters.Arg("label", Label))})
	if err != nil {
		return nil, fmt.Errorf("listing containers on %s: %w", HostName(h.SSH), err)
	}

	summaries = slices.DeleteFunc(summaries, func(summary container.Summary) bool {
		return role != "" && !Owns(role, summary.Labels, strings.TrimPrefix(summary.Names[0], "/"))
	})
	slices.SortFunc(summaries, func(a, b container.Summary) int { return strings.Compare(a.Names[0], b.Names[0]) })

	return summaries, nil
}

// HasImage reports whether the image ref is on the host.
func (h *Host) HasImage(ctx context.Context, ref string) (bool, error) {
	_, err := h.api.ImageInspect(ctx, ref)
	switch {
	case errdefs.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("inspecting image %s on %s: %w", ref, HostName(h.SSH), err)
	}

	return true, nil
}

// HasVolume reports whether the volume name exists. It refuses a volume of that name that role does not own.
func (h *Host) HasVolume(ctx context.Context, role Role, name string) (bool, error) {
	existing, err := h.api.VolumeInspect(ctx, name)
	switch {
	case errdefs.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("inspecting volume %s on %s: %w", name, HostName(h.SSH), err)
	case !Owns(role, existing.Labels, name):
		return false, h.refuse("volume", name, existing.Labels)
	}

	return true, nil
}

// EnsureVolume creates the volume with the label of role, or keeps it when role owns it.
// It refuses a volume of the same name that role does not own.
func (h *Host) EnsureVolume(ctx context.Context, role Role, name string) error {
	exists, err := h.HasVolume(ctx, role, name)
	if exists || err != nil {
		return err
	}
	// The create succeeds on a volume that appeared after the inspect.
	made, err := h.api.VolumeCreate(ctx, volume.CreateOptions{Name: name, Labels: map[string]string{Label: string(role)}})
	if err != nil {
		return fmt.Errorf("creating volume %s on %s: %w", name, HostName(h.SSH), err)
	}

	if !Owns(role, made.Labels, name) {
		return h.refuse("volume", name, made.Labels)
	}

	return nil
}

// Volumes lists the names of the labeled volumes that role owns, sorted.
func (h *Host) Volumes(ctx context.Context, role Role) ([]string, error) {
	list, err := h.api.VolumeList(ctx, volume.ListOptions{Filters: filters.NewArgs(filters.Arg("label", Label))})
	if err != nil {
		return nil, fmt.Errorf("listing volumes on %s: %w", HostName(h.SSH), err)
	}

	var names []string

	for _, v := range list.Volumes {
		if Owns(role, v.Labels, v.Name) {
			names = append(names, v.Name)
		}
	}

	slices.Sort(names)

	return names, nil
}

// RemoveVolume removes a labeled volume. An absent volume is no error, and a volume without the label
// is refused.
func (h *Host) RemoveVolume(ctx context.Context, name string) error {
	existing, err := h.api.VolumeInspect(ctx, name)
	if errdefs.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("inspecting volume %s on %s: %w", name, HostName(h.SSH), err)
	}

	if _, ok := existing.Labels[Label]; !ok {
		return h.refuse("volume", name, existing.Labels)
	}

	if err := h.api.VolumeRemove(ctx, name, false); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("removing volume %s on %s: %w", name, HostName(h.SSH), err)
	}

	return nil
}

// Rollback removes each container that Ensure created, the last one first, each within cleanupTimeout
// also after a cancel. A volume stays, because each setup job guards its content with a marker file.
func (h *Host) Rollback(ctx context.Context) error {
	h.mu.Lock()
	containers := slices.Clone(h.containers)
	h.mu.Unlock()

	var errs []error
	for _, name := range slices.Backward(containers) {
		errs = append(errs, h.cleanup(ctx, name))
	}

	return errors.Join(errs...)
}

func (h *Host) cleanup(ctx context.Context, name string) error {
	ctx, cancel := cleanupContext(ctx)
	defer cancel()

	return h.Remove(ctx, name)
}

func (h *Host) refuse(kind, name string, labels map[string]string) error {
	if _, ok := labels[Label]; !ok {
		return fmt.Errorf("%s %s on %s exists without the %s label, provoor does not touch it, remove or rename it", kind, name, HostName(h.SSH), Label)
	}

	return fmt.Errorf("%s %s on %s belongs to another cluster, run provoor down for that cluster first", kind, name, HostName(h.SSH))
}

func cleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

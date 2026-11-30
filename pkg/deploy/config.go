package deploy

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"gopkg.in/yaml.v3"

	"github.com/han0110/provoor/pkg/docker"
)

const (
	sidecarDCGM = "dcgm-exporter"
	sidecarNode = "node-exporter"
)

const (
	// CoordinatorName labels the coordinator in the log and in the dump files.
	CoordinatorName          = "coordinator"
	defaultImageRepository   = "ghcr.io/han0110/provoor/"
	defaultTelemetryInterval = 100 * time.Millisecond
	maxVerbose               = 2
)

// Config holds the cluster keys that each zkVM shares.
type Config struct {
	Zkvm string `yaml:"zkvm"`
	// The volumes take their names from it, so an image rebuilt under another tag shares them.
	ZkvmVersion string `yaml:"zkvm_version"`
	// The default is ghcr.io/han0110/provoor/<zkvm>.
	Image string `yaml:"image"`
	// The default is zkvm_version.
	ImageTag string `yaml:"image_tag"`
	// 0 is info, 1 is debug, and 2 is trace.
	Verbose     int       `yaml:"verbose"`
	Guests      []Guest   `yaml:"guests"`
	Coordinator Node      `yaml:"coordinator"`
	Workers     []Worker  `yaml:"workers"`
	Telemetry   Telemetry `yaml:"telemetry"`
}

// Node is one host of the cluster.
type Node struct {
	// Empty means the local daemon. Containers behind one destination dial each other over loopback.
	SSH string `yaml:"ssh"`
	// Required when another host dials this one.
	IP string `yaml:"ip"`
}

// Worker is one worker of the cluster. A ZisK worker spans the GPUs of its host. An OpenVM worker takes one
// GPU, and its position is its prover id.
type Worker struct {
	Node `yaml:",inline"`
	GPU  GPU `yaml:"gpu"`
}

// GPU selects the GPUs of one container.
type GPU struct {
	// GPU indexes as nvidia-smi shows them.
	DeviceIDs []int `yaml:"device_ids"`
}

// Guest is one guest program. Each source is a local path or an http(s) URL.
type Guest struct {
	ELF string `yaml:"elf"`
	VK  string `yaml:"vk"`
}

// Telemetry configures the metric exporters next to the cluster.
type Telemetry struct {
	// The default is 100. DCGM refreshes profiling fields at 10 Hz, so a shorter interval stores duplicates.
	IntervalMs int       `yaml:"interval_ms"`
	Sidecars   []Sidecar `yaml:"sidecars"`
}

// Sidecar is one metric exporter on a host of the cluster.
type Sidecar struct {
	SSH string `yaml:"ssh"`
	// dcgm-exporter or node-exporter.
	Kind string `yaml:"kind"`
	// Such as 127.0.0.1:5555. Empty embeds an engine, which takes each GPU and SYS_ADMIN.
	NVHostEngine string `yaml:"nv_hostengine"`
}

// Zkvm reads the zkvm key of a configuration file, which selects the loader of the file.
func Zkvm(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading the cluster configuration: %w", err)
	}

	var peek struct {
		Zkvm string `yaml:"zkvm"`
	}
	if err := yaml.Unmarshal(raw, &peek); err != nil {
		return "", fmt.Errorf("parsing %s: %w", path, err)
	}

	return peek.Zkvm, nil
}

// Decode decodes a configuration file into cfg and rejects each unknown key.
func Decode(path string, cfg any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading the cluster configuration: %w", err)
	}

	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)

	if err := decoder.Decode(cfg); err != nil {
		return fmt.Errorf("parsing %s: %w", path, err)
	}

	return nil
}

// SetDefaults sets the default image and image tag.
func (c *Config) SetDefaults() {
	if c.Image == "" {
		c.Image = defaultImageRepository + c.Zkvm
	}

	if c.ImageTag == "" {
		c.ImageTag = c.ZkvmVersion
	}
}

// Validate checks the shared keys for the backend zkvm.
func (c *Config) Validate(zkvm string) error {
	if c.Zkvm != zkvm {
		return fmt.Errorf("zkvm is %q, set it to %s", c.Zkvm, zkvm)
	}

	if c.ZkvmVersion == "" {
		return fmt.Errorf("zkvm_version is required, set it to the zkVM release of the image, such as 1.4.0-alpha")
	}

	if c.Verbose < 0 || c.Verbose > maxVerbose {
		return fmt.Errorf("verbose is %d, set it to 0, 1, or 2", c.Verbose)
	}

	if len(c.Guests) == 0 {
		return fmt.Errorf("guests is empty, add at least one guest with elf and vk")
	}

	for i, guest := range c.Guests {
		if guest.ELF == "" {
			return fmt.Errorf("guests[%d].elf is required, set it to a local path or an http(s) URL", i)
		}

		if guest.VK == "" {
			return fmt.Errorf("guests[%d].vk is required, set it to a local path or an http(s) URL", i)
		}
	}

	if len(c.Workers) == 0 {
		return fmt.Errorf("workers is empty, at least one worker is required")
	}

	for i, worker := range c.Workers {
		if err := worker.GPU.validate(fmt.Sprintf("workers[%d].gpu.device_ids", i)); err != nil {
			return err
		}

		if worker.SSH != c.Coordinator.SSH && c.Coordinator.IP == "" {
			return fmt.Errorf("coordinator.ip is required, because the worker on %s is not on the coordinator host and dials it", docker.HostName(worker.SSH))
		}
	}

	return c.Telemetry.Validate(c.Hosts())
}

// Hosts lists the SSH destinations of the coordinator and the workers, the coordinator first.
func (c *Config) Hosts() []string {
	hosts := make([]string, 0, 1+len(c.Workers))

	hosts = append(hosts, c.Coordinator.SSH)
	for _, worker := range c.Workers {
		hosts = append(hosts, worker.SSH)
	}

	return hosts
}

// CoordinatorHost returns the address at which a container on the host ssh reaches the coordinator.
func (c *Config) CoordinatorHost(ssh string) string {
	if ssh == c.Coordinator.SSH {
		return "127.0.0.1"
	}

	return c.Coordinator.IP
}

// HostPort joins host and port. It accepts an IPv6 host with or without its brackets.
func HostPort(host string, port int) string {
	return net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(port))
}

// Base returns c, so a backend that embeds Config gives the engine the shared keys.
func (c *Config) Base() *Config {
	return c
}

// ImageRef returns the image reference of the cluster.
func (c *Config) ImageRef() string {
	return c.Image + ":" + c.ImageTag
}

func (g GPU) validate(key string) error {
	if len(g.DeviceIDs) == 0 {
		return fmt.Errorf("%s is required, list the GPU indexes of the worker, such as [0]", key)
	}

	seen := map[int]bool{}

	for _, id := range g.DeviceIDs {
		if id < 0 {
			return fmt.Errorf("%s holds %d, set non-negative GPU indexes", key, id)
		}

		if seen[id] {
			return fmt.Errorf("%s repeats %d, list each GPU index once", key, id)
		}

		seen[id] = true
	}

	return nil
}

func (g GPU) ids() []string {
	ids := make([]string, len(g.DeviceIDs))
	for i, id := range g.DeviceIDs {
		ids[i] = strconv.Itoa(id)
	}

	return ids
}

// DeviceRequest requests the GPUs of g.
func (g GPU) DeviceRequest() container.DeviceRequest {
	return container.DeviceRequest{DeviceIDs: g.ids(), Capabilities: [][]string{{"gpu"}}}
}

// Resources requests the GPUs of g with an unlimited memlock.
func (g GPU) Resources() container.Resources {
	return container.Resources{
		Ulimits:        MemlockUnlimited(),
		DeviceRequests: []container.DeviceRequest{g.DeviceRequest()},
	}
}

func (t Telemetry) interval() time.Duration {
	if t.IntervalMs <= 0 {
		return defaultTelemetryInterval
	}

	return time.Duration(t.IntervalMs) * time.Millisecond
}

// Validate checks the sidecars against the SSH destinations of the cluster.
func (t Telemetry) Validate(destinations []string) error {
	type placement struct{ ssh, kind string }

	seen := map[placement]bool{}

	for i, sidecar := range t.Sidecars {
		if sidecar.Kind != sidecarDCGM && sidecar.Kind != sidecarNode {
			return fmt.Errorf("telemetry.sidecars[%d].kind %q is not valid, set %s or %s", i, sidecar.Kind, sidecarDCGM, sidecarNode)
		}

		if sidecar.NVHostEngine != "" && sidecar.Kind != sidecarDCGM {
			return fmt.Errorf("telemetry.sidecars[%d].nv_hostengine is set, but only %s reads it, remove the key", i, sidecarDCGM)
		}

		if !slices.Contains(destinations, sidecar.SSH) {
			return fmt.Errorf("telemetry.sidecars[%d].ssh %q runs no coordinator or worker, set the ssh of a cluster host", i, sidecar.SSH)
		}

		at := placement{sidecar.SSH, sidecar.Kind}
		if seen[at] {
			return fmt.Errorf("telemetry.sidecars[%d] repeats %s on host %q, remove one of the entries", i, sidecar.Kind, sidecar.SSH)
		}

		seen[at] = true
	}

	return nil
}

// WorkerNameFormat formats the label of a worker from its position and its GPU ids.
const WorkerNameFormat = "worker_%d-gpu_%s"

// WorkerName returns the label of the worker at index.
func WorkerName(index int, gpu GPU) string {
	return fmt.Sprintf(WorkerNameFormat, index, strings.Join(gpu.ids(), "_"))
}

// RustLog returns the RUST_LOG level of a verbose value.
func RustLog(verbose int) string {
	return [...]string{"info", "debug", "trace"}[verbose]
}

// Journald sends the log of a container to journald under its name, so the log outlives the container.
func Journald(name string) container.LogConfig {
	return container.LogConfig{Type: "journald", Config: map[string]string{"tag": name}}
}

// MemlockUnlimited lifts the memlock limit, which GPU provers need for pinned memory.
func MemlockUnlimited() []*container.Ulimit {
	return []*container.Ulimit{{Name: "memlock", Soft: -1, Hard: -1}}
}

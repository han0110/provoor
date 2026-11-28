package deploy

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"gopkg.in/yaml.v3"

	"github.com/han0110/provoor/internal/docker"
)

const (
	sidecarDCGM = "dcgm-exporter"
	sidecarNode = "node-exporter"
)

const CoordinatorName = "coordinator"

type Config struct {
	Zkvm string `yaml:"zkvm"`
	// ZkvmVersion names the volumes, so an image rebuilt under another tag shares them.
	ZkvmVersion string    `yaml:"zkvm_version"`
	Image       string    `yaml:"image"`
	ImageTag    string    `yaml:"image_tag"`
	Verbose     int       `yaml:"verbose"`
	Guests      []Guest   `yaml:"guests"`
	Coordinator Node      `yaml:"coordinator"`
	Workers     []Worker  `yaml:"workers"`
	Telemetry   Telemetry `yaml:"telemetry"`
}

// An empty SSH is the local daemon. Entries with one SSH destination dial each other over loopback.
type Node struct {
	SSH string `yaml:"ssh"`
	IP  string `yaml:"ip"`
}

// A ZisK worker spans the GPUs of its host.
// An OpenVM worker takes one GPU, and its position is its prover id.
type Worker struct {
	Node `yaml:",inline"`
	GPU  GPU `yaml:"gpu"`
}

type GPU struct {
	DeviceIDs []int `yaml:"device_ids"`
}

type Guest struct {
	ELF string `yaml:"elf"`
	VK  string `yaml:"vk"`
}

type Telemetry struct {
	// DCGM refreshes profiling fields at 10 Hz, so a shorter interval stores duplicates.
	IntervalMs int       `yaml:"interval_ms"`
	Sidecars   []Sidecar `yaml:"sidecars"`
}

type Sidecar struct {
	SSH  string `yaml:"ssh"`
	Kind string `yaml:"kind"`
	// An empty NVHostEngine embeds an engine, which takes each GPU and SYS_ADMIN.
	NVHostEngine string `yaml:"nv_hostengine"`
}

func Zkvm(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var peek struct {
		Zkvm string `yaml:"zkvm"`
	}
	if err := yaml.Unmarshal(raw, &peek); err != nil {
		return "", fmt.Errorf("parsing %s: %w", path, err)
	}
	return peek.Zkvm, nil
}

func Decode(path string, cfg any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)
	if err := decoder.Decode(cfg); err != nil {
		return fmt.Errorf("parsing %s: %w", path, err)
	}
	return nil
}

func (c *Config) SetDefaults() {
	if c.Image == "" {
		c.Image = "ghcr.io/han0110/provoor/" + c.Zkvm
	}
	if c.ImageTag == "" {
		c.ImageTag = c.ZkvmVersion
	}
}

func (c *Config) Validate(zkvm string) error {
	if c.Zkvm != zkvm {
		return fmt.Errorf("zkvm %q is not %s", c.Zkvm, zkvm)
	}
	if c.ZkvmVersion == "" {
		return fmt.Errorf("zkvm_version is required")
	}
	if c.Verbose < 0 || c.Verbose > 2 {
		return fmt.Errorf("verbose %d is out of range 0 to 2", c.Verbose)
	}
	if len(c.Guests) == 0 {
		return fmt.Errorf("at least one guest is required")
	}
	for i, guest := range c.Guests {
		if guest.ELF == "" {
			return fmt.Errorf("guest %d is missing elf", i)
		}
		if guest.VK == "" {
			return fmt.Errorf("guest %d is missing vk", i)
		}
	}
	if len(c.Workers) == 0 {
		return fmt.Errorf("at least one worker is required")
	}
	for i, worker := range c.Workers {
		if err := worker.GPU.Validate(); err != nil {
			return fmt.Errorf("worker %d: %w", i, err)
		}
		if worker.SSH != c.Coordinator.SSH && c.Coordinator.IP == "" {
			return fmt.Errorf("worker on %s is not co-located with the coordinator, coordinator ip is required", docker.HostName(worker.SSH))
		}
	}
	return c.Telemetry.Validate(c.Hosts())
}

// Hosts lists the SSH destinations of the coordinator and the workers, the coordinator first.
func (c *Config) Hosts() []string {
	hosts := []string{c.Coordinator.SSH}
	for _, worker := range c.Workers {
		hosts = append(hosts, worker.SSH)
	}
	return hosts
}

func (c *Config) CoordinatorHost(ssh string) string {
	if ssh == c.Coordinator.SSH {
		return "127.0.0.1"
	}
	return c.Coordinator.IP
}

func (c *Config) Base() *Config {
	return c
}

func (c *Config) ImageRef() string {
	return c.Image + ":" + c.ImageTag
}

func (g GPU) Validate() error {
	if len(g.DeviceIDs) == 0 {
		return fmt.Errorf("gpu device_ids is required")
	}
	seen := map[int]bool{}
	for _, id := range g.DeviceIDs {
		if id < 0 {
			return fmt.Errorf("gpu device_ids expects non-negative ids, got %d", id)
		}
		if seen[id] {
			return fmt.Errorf("gpu device_ids repeats %d", id)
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

func (g GPU) DeviceRequest() container.DeviceRequest {
	return container.DeviceRequest{DeviceIDs: g.ids(), Capabilities: [][]string{{"gpu"}}}
}

func (g GPU) Resources() container.Resources {
	return container.Resources{
		Ulimits:        MemlockUnlimited(),
		DeviceRequests: []container.DeviceRequest{g.DeviceRequest()},
	}
}

func (t Telemetry) interval() time.Duration {
	if t.IntervalMs <= 0 {
		return 100 * time.Millisecond
	}
	return time.Duration(t.IntervalMs) * time.Millisecond
}

func (t Telemetry) Validate(destinations []string) error {
	type placement struct{ ssh, kind string }
	seen := map[placement]bool{}
	for i, sidecar := range t.Sidecars {
		if sidecar.Kind != sidecarDCGM && sidecar.Kind != sidecarNode {
			return fmt.Errorf("telemetry sidecar %d kind %q is not %s or %s", i, sidecar.Kind, sidecarDCGM, sidecarNode)
		}
		if sidecar.NVHostEngine != "" && sidecar.Kind != sidecarDCGM {
			return fmt.Errorf("telemetry sidecar %d sets nv_hostengine, which only %s reads", i, sidecarDCGM)
		}
		if !slices.Contains(destinations, sidecar.SSH) {
			return fmt.Errorf("telemetry sidecar %d names host %q, which runs no coordinator or worker", i, sidecar.SSH)
		}
		at := placement{sidecar.SSH, sidecar.Kind}
		if seen[at] {
			return fmt.Errorf("telemetry sidecar %s on host %q repeats", sidecar.Kind, sidecar.SSH)
		}
		seen[at] = true
	}
	return nil
}

const WorkerNameFormat = "worker_%d-gpu_%s"

func WorkerName(index int, gpu GPU) string {
	return fmt.Sprintf(WorkerNameFormat, index, strings.Join(gpu.ids(), "_"))
}

func RustLog(verbose int) string {
	return [...]string{"info", "debug", "trace"}[verbose]
}

func Journald(name string) container.LogConfig {
	return container.LogConfig{Type: "journald", Config: map[string]string{"tag": name}}
}

func MemlockUnlimited() []*container.Ulimit {
	return []*container.Ulimit{{Name: "memlock", Soft: -1, Hard: -1}}
}

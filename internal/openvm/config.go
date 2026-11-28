// Package openvm deploys an OpenVM proving cluster and proves against it.
package openvm

import (
	"fmt"
	"time"

	"github.com/han0110/provoor/internal/deploy"
	"github.com/han0110/provoor/internal/prove"
)

type Config struct {
	deploy.Config `yaml:",inline"`
	Prover        ProverConfig `yaml:"config"`

	programs []program
}

// The one GPU id names the container and its port.
func deviceID(worker deploy.Worker) int {
	return worker.GPU.DeviceIDs[0]
}

// The manager and the workers must agree on the prover capacities.
type ProverConfig struct {
	AppProvers      int `yaml:"app_provers"`
	LeafProvers     int `yaml:"leaf_provers"`
	InternalProvers int `yaml:"internal_provers"`
	// Left to the VM, the segment memory of two app provers can exhaust a 32 GB card.
	SegmentMemory int64 `yaml:"segment_memory"`
	TimeoutSecs   int   `yaml:"timeout_secs"` // the manager's watchdog deadline per proof
	ShmSizeGB     int   `yaml:"shm_size_gb"`  // /dev/shm of the worker and keygen containers
}

func Load(path string) (*Config, error) {
	cfg := &Config{}
	if err := deploy.Decode(path, cfg); err != nil {
		return nil, err
	}
	cfg.setDefaults()
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid %s: %w", path, err)
	}
	return cfg, nil
}

// The image has no default for the capacities, and its proof deadline is shorter than the budget.
func (cfg *Config) setDefaults() {
	cfg.Config.SetDefaults()
	if cfg.Prover.AppProvers == 0 {
		cfg.Prover.AppProvers = 2
	}
	if cfg.Prover.LeafProvers == 0 {
		cfg.Prover.LeafProvers = 2
	}
	if cfg.Prover.InternalProvers == 0 {
		cfg.Prover.InternalProvers = 1
	}
	if cfg.Prover.ShmSizeGB == 0 {
		cfg.Prover.ShmSizeGB = 2
	}
	if cfg.Prover.SegmentMemory == 0 {
		cfg.Prover.SegmentMemory = 15 << 30
	}
	if cfg.Prover.TimeoutSecs == 0 {
		cfg.Prover.TimeoutSecs = int(prove.DefaultBudget / time.Second)
	}
}

func (cfg *Config) validate() error {
	if err := cfg.Config.Validate("openvm"); err != nil {
		return err
	}
	seenGPU := map[string]bool{}
	seenWorkerURL := map[string]bool{}
	for i, worker := range cfg.Workers {
		if len(worker.GPU.DeviceIDs) != 1 {
			return fmt.Errorf("worker %d gpu device_ids expects exactly one id, got %v", i, worker.GPU.DeviceIDs)
		}
		// The coordinator dials each worker back at its advertised URL.
		if worker.SSH != cfg.Coordinator.SSH && worker.IP == "" {
			return fmt.Errorf("%s is not co-located with the coordinator, worker ip is required", deploy.WorkerName(i, worker.GPU))
		}
		key := fmt.Sprintf("%s/%d", worker.SSH, deviceID(worker))
		if seenGPU[key] {
			return fmt.Errorf("duplicate worker gpu %d on host %q", deviceID(worker), worker.SSH)
		}
		seenGPU[key] = true
		advertised := workerURL(worker)
		if seenWorkerURL[advertised] {
			return fmt.Errorf("%s advertises %s, already advertised by another worker", deploy.WorkerName(i, worker.GPU), advertised)
		}
		seenWorkerURL[advertised] = true
	}

	for name, value := range map[string]int{
		"app_provers":      cfg.Prover.AppProvers,
		"leaf_provers":     cfg.Prover.LeafProvers,
		"internal_provers": cfg.Prover.InternalProvers,
		"shm_size_gb":      cfg.Prover.ShmSizeGB,
	} {
		if value < 1 {
			return fmt.Errorf("%s expects a positive integer, got %d", name, value)
		}
	}
	if cfg.Prover.SegmentMemory < 0 {
		return fmt.Errorf("segment_memory expects a non-negative byte count, got %d", cfg.Prover.SegmentMemory)
	}
	if cfg.Prover.TimeoutSecs < 0 {
		return fmt.Errorf("timeout_secs expects a non-negative integer, got %d", cfg.Prover.TimeoutSecs)
	}
	return nil
}

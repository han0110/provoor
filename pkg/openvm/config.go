// Package openvm deploys an OpenVM proving cluster and proves against it.
package openvm

import (
	"fmt"
	"time"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/prove"
)

const (
	defaultAppProvers      = 2
	defaultLeafProvers     = 2
	defaultInternalProvers = 1
	defaultShmSizeGB       = 2
	defaultSegmentMemory   = 15 << 30
)

// Config is the configuration of an OpenVM cluster. An OpenVM worker takes one GPU, and its position is its
// prover id.
type Config struct {
	deploy.Config `yaml:",inline"`
	Prover        ProverConfig `yaml:"config"`

	programs []program
}

func deviceID(worker deploy.Worker) int {
	return worker.GPU.DeviceIDs[0]
}

// ProverConfig holds the prover capacities. The manager and the workers must agree on them.
type ProverConfig struct {
	// The default is 2.
	AppProvers int `yaml:"app_provers"`
	// The default is 2.
	LeafProvers int `yaml:"leaf_provers"`
	// The default is 1.
	InternalProvers int `yaml:"internal_provers"`
	// Bytes, 15 GiB by default. Left to the VM, the segment memory of two app provers can exhaust a 32 GB card.
	SegmentMemory int64 `yaml:"segment_memory"`
	// The manager watchdog deadline for each proof. The default is the proof budget of serve.
	TimeoutSecs int `yaml:"timeout_secs"`
	// The /dev/shm size of the worker and keygen containers in GiB. The default is 2.
	ShmSizeGB int `yaml:"shm_size_gb"`
}

// Load reads, defaults, and validates the configuration file of an OpenVM cluster.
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
	cfg.SetDefaults()

	if cfg.Prover.AppProvers == 0 {
		cfg.Prover.AppProvers = defaultAppProvers
	}

	if cfg.Prover.LeafProvers == 0 {
		cfg.Prover.LeafProvers = defaultLeafProvers
	}

	if cfg.Prover.InternalProvers == 0 {
		cfg.Prover.InternalProvers = defaultInternalProvers
	}

	if cfg.Prover.ShmSizeGB == 0 {
		cfg.Prover.ShmSizeGB = defaultShmSizeGB
	}

	if cfg.Prover.SegmentMemory == 0 {
		cfg.Prover.SegmentMemory = defaultSegmentMemory
	}

	if cfg.Prover.TimeoutSecs == 0 {
		cfg.Prover.TimeoutSecs = int(prove.DefaultBudget / time.Second)
	}
}

func (cfg *Config) validate() error {
	if err := cfg.Validate("openvm"); err != nil {
		return err
	}

	seenGPU := map[string]bool{}
	seenWorkerURL := map[string]bool{}

	for i, worker := range cfg.Workers {
		if len(worker.GPU.DeviceIDs) != 1 {
			return fmt.Errorf("workers[%d].gpu.device_ids holds %v, an OpenVM worker takes exactly one GPU, list one worker for each GPU", i, worker.GPU.DeviceIDs)
		}

		if worker.SSH != cfg.Coordinator.SSH && worker.IP == "" {
			return fmt.Errorf("workers[%d].ip is required, because the worker is not on the coordinator host and the coordinator dials it", i)
		}

		key := fmt.Sprintf("%s/%d", worker.SSH, deviceID(worker))
		if seenGPU[key] {
			return fmt.Errorf("workers[%d] repeats gpu %d on host %q, give each worker its own GPU", i, deviceID(worker), worker.SSH)
		}

		seenGPU[key] = true

		advertised := workerURL(worker)
		if seenWorkerURL[advertised] {
			return fmt.Errorf("workers[%d] advertises %s, which another worker advertises, give each worker its own ip", i, advertised)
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
			return fmt.Errorf("config.%s is %d, set a positive integer or remove the key", name, value)
		}
	}

	if cfg.Prover.SegmentMemory < 0 {
		return fmt.Errorf("config.segment_memory is %d, set a non-negative byte count or remove the key", cfg.Prover.SegmentMemory)
	}

	if cfg.Prover.TimeoutSecs < 0 {
		return fmt.Errorf("config.timeout_secs is %d, set a non-negative integer or remove the key", cfg.Prover.TimeoutSecs)
	}

	return nil
}

// Package zisk deploys a ZisK proving cluster and proves against it.
package zisk

import (
	"fmt"

	"github.com/han0110/provoor/pkg/deploy"
)

const (
	defaultShmSizeGB = 64
	defaultMPINp     = 1
)

// Config is the configuration of a ZisK cluster. A ZisK worker spans each GPU of its host, so each worker
// has its own host.
type Config struct {
	deploy.Config `yaml:",inline"`
	Prover        ProverConfig `yaml:"config"`

	guests []resolvedGuest
}

// ProverConfig holds the worker flags. Each field but ShmSizeGB maps onto one mpirun or zisk-worker-gpu
// flag, and a zero value leaves the flag out.
type ProverConfig struct {
	// The /dev/shm size of the worker and the guest setup in GiB. The default is 64.
	ShmSizeGB int `yaml:"shm_size_gb"`
	// The default is 1.
	MPINp int `yaml:"mpi_np"`
	// The default is mpi_np divided by the NUMA node count of the host, at least 1.
	MPINumaPpr int `yaml:"mpi_numa_ppr"`
	// RAYON_NUM_THREADS of each rank.
	MPIThreads           int  `yaml:"mpi_threads"`
	MaxStreams           int  `yaml:"max_streams"`
	NumberThreadsWitness int  `yaml:"number_threads_witness"`
	MaxWitnessStored     int  `yaml:"max_witness_stored"`
	MinimalMemory        bool `yaml:"minimal_memory"`
	// The GPU planner, the default, is about 6% faster but aborts the worker above 1024 Main segments.
	CPUMops bool `yaml:"cpu_mops"`
}

// Load reads, defaults, and validates the configuration file of a ZisK cluster.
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

func (cfg *Config) setDefaults() {
	cfg.SetDefaults()

	if cfg.Prover.ShmSizeGB == 0 {
		cfg.Prover.ShmSizeGB = defaultShmSizeGB
	}

	if cfg.Prover.MPINp == 0 {
		cfg.Prover.MPINp = defaultMPINp
	}
}

func (cfg *Config) validate() error {
	if err := cfg.Validate("zisk"); err != nil {
		return err
	}

	seenSSH := map[string]bool{}
	for i, worker := range cfg.Workers {
		if seenSSH[worker.SSH] {
			return fmt.Errorf("workers[%d].ssh %q repeats a worker host, a ZisK worker spans each GPU of its host, list one worker for each host", i, worker.SSH)
		}

		seenSSH[worker.SSH] = true
	}

	for name, value := range map[string]int{
		"shm_size_gb":            cfg.Prover.ShmSizeGB,
		"mpi_np":                 cfg.Prover.MPINp,
		"mpi_numa_ppr":           cfg.Prover.MPINumaPpr,
		"mpi_threads":            cfg.Prover.MPIThreads,
		"max_streams":            cfg.Prover.MaxStreams,
		"number_threads_witness": cfg.Prover.NumberThreadsWitness,
		"max_witness_stored":     cfg.Prover.MaxWitnessStored,
	} {
		if value < 0 {
			return fmt.Errorf("config.%s is %d, set a non-negative integer or remove the key", name, value)
		}
	}

	return nil
}

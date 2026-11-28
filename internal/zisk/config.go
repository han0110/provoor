// Package zisk deploys a ZisK proving cluster and proves against it.
package zisk

import (
	"fmt"

	"github.com/han0110/provoor/internal/deploy"
)

type Config struct {
	deploy.Config `yaml:",inline"`
	Prover        ProverConfig `yaml:"config"`

	guests []resolvedGuest
}

// Each field but ShmSizeGB maps onto one mpirun or zisk-worker-gpu flag.
type ProverConfig struct {
	ShmSizeGB int `yaml:"shm_size_gb"`
	MPINp     int `yaml:"mpi_np"`
	// MPINumaPpr defaults to MPINp divided by the NUMA node count of the host, at least 1.
	MPINumaPpr int `yaml:"mpi_numa_ppr"`
	// MPIThreads is RAYON_NUM_THREADS of each rank.
	MPIThreads           int  `yaml:"mpi_threads"`
	MaxStreams           int  `yaml:"max_streams"`
	NumberThreadsWitness int  `yaml:"number_threads_witness"`
	MaxWitnessStored     int  `yaml:"max_witness_stored"`
	MinimalMemory        bool `yaml:"minimal_memory"`
	// The GPU planner of memory ops is about 6% faster but aborts the worker above 1024 Main segments.
	CPUMops bool `yaml:"cpu_mops"`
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

func (cfg *Config) setDefaults() {
	cfg.Config.SetDefaults()
	if cfg.Prover.ShmSizeGB == 0 {
		cfg.Prover.ShmSizeGB = 64
	}
	if cfg.Prover.MPINp == 0 {
		cfg.Prover.MPINp = 1
	}
}

func (cfg *Config) validate() error {
	if err := cfg.Config.Validate("zisk"); err != nil {
		return err
	}
	seenSSH := map[string]bool{}
	for _, worker := range cfg.Workers {
		if seenSSH[worker.SSH] {
			return fmt.Errorf("duplicate worker host %q, one worker entry per host", worker.SSH)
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
			return fmt.Errorf("%s expects a non-negative integer, got %d", name, value)
		}
	}
	return nil
}

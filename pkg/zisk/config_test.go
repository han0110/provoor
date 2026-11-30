package zisk

import (
	"strings"
	"testing"

	"github.com/han0110/provoor/pkg/deploy/deploytest"
)

const zkvmVersion = "1.2.0-alpha"

const minimalConfig = `
zkvm: zisk
zkvm_version: 1.2.0-alpha
guests:
  - elf: /guests/a.elf
    vk: /guests/a.vk
coordinator:
  ssh: user@10.0.0.1
  ip: 10.0.0.1
workers:
  - ssh: user@10.0.0.1
    gpu:
      device_ids: [0]
  - ssh: user@10.0.0.2
    gpu:
      device_ids: [0, 1]
`

func minimal(t *testing.T) *Config {
	t.Helper()

	cfg, err := Load(deploytest.WriteConfig(t, minimalConfig))
	if err != nil {
		t.Fatal(err)
	}

	return cfg
}

func TestLoadDefaults(t *testing.T) {
	for _, tc := range []struct {
		name, edit, image, imageTag string
		prover                      ProverConfig
	}{
		{name: "defaults", image: "ghcr.io/han0110/provoor/zisk", imageTag: zkvmVersion, prover: ProverConfig{ShmSizeGB: 64, MPINp: 1}},
		{
			name: "set",
			edit: "image: ghcr.io/example/zisk\nimage_tag: local\nconfig:\n  shm_size_gb: 32\n  mpi_np: 2\n  mpi_numa_ppr: 1\n  mpi_threads: 32\n" +
				"  max_streams: 4\n  number_threads_witness: 8\n  max_witness_stored: 4\n  minimal_memory: true\n  cpu_mops: true\n",
			image: "ghcr.io/example/zisk", imageTag: "local",
			prover: ProverConfig{
				ShmSizeGB: 32, MPINp: 2, MPINumaPpr: 1, MPIThreads: 32, MaxStreams: 4,
				NumberThreadsWitness: 8, MaxWitnessStored: 4, MinimalMemory: true, CPUMops: true,
			},
		},
	} {
		cfg, err := Load(deploytest.WriteConfig(t, minimalConfig+tc.edit))
		if err != nil {
			t.Fatal(err)
		}
		// A tag names the image alone, so the volumes stay keyed on the release.
		if cfg.Image != tc.image || cfg.ImageTag != tc.imageTag || cfg.ZkvmVersion != zkvmVersion || cfg.Prover != tc.prover {
			t.Errorf("%s: image %s:%s, version %s, prover %+v, want %s:%s, 1.2.0-alpha, %+v",
				tc.name, cfg.Image, cfg.ImageTag, cfg.ZkvmVersion, cfg.Prover, tc.image, tc.imageTag, tc.prover)
		}
	}
}

// Each case replaces old with new in the valid base, or appends new when old is empty.
func TestLoadValidation(t *testing.T) {
	for _, tc := range []struct{ name, old, new, wantErr string }{
		{"wrong zkvm", "zkvm: zisk", "zkvm: openvm", "zkvm"},
		{"no workers", minimalConfig[strings.Index(minimalConfig, "workers:"):], "workers: []\n", "at least one worker"},
		{"duplicate worker host", "user@10.0.0.2", "user@10.0.0.1", "workers[1].ssh \"user@10.0.0.1\" repeats a worker host"},
		{"remote worker without coordinator ip", "  ip: 10.0.0.1\n", "", "coordinator.ip"},
		{"negative mpi_np", "", "config:\n  mpi_np: -1\n", "config.mpi_np"},
		{"worker without a gpu selection", "    gpu:\n      device_ids: [0]\n", "", "workers[0].gpu.device_ids is required"},
		{"worker naming a gpu count", "      device_ids: [0]\n", "      count: 1\n", "field count not found in type deploy.GPU"},
	} {
		config := minimalConfig + tc.new
		if tc.old != "" {
			config = strings.Replace(minimalConfig, tc.old, tc.new, 1)
		}

		if _, err := Load(deploytest.WriteConfig(t, config)); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: err = %v, want mention of %q", tc.name, err, tc.wantErr)
		}
	}
}

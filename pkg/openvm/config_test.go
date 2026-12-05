package openvm

import (
	"strings"
	"testing"

	"github.com/han0110/provoor/pkg/deploy/deploytest"
)

const minimalConfig = `
zkvm: openvm
zkvm_version: 2.x.0-preview.2
guests:
  - elf: /guests/stateless-validator-ethrex-openvm-v2.x.0-preview.2.elf
    vk: /guests/stateless-validator-ethrex-openvm-v2.x.0-preview.2.vk
coordinator:
  ssh: user@10.0.0.1
  ip: 10.0.0.1
workers:
  - ssh: user@10.0.0.1
    gpu:
      device_ids: [0]
  - ssh: user@10.0.0.2
    ip: 10.0.0.2
    gpu:
      device_ids: [0]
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
		{
			name: "defaults", image: "ghcr.io/han0110/provoor/openvm", imageTag: "2.x.0-preview.2",
			prover: ProverConfig{AppProvers: 2, LeafProvers: 2, InternalProvers: 1, TimeoutSecs: 600, ShmSizeGB: 2, SegmentMemory: 15 << 30},
		},
		{
			name: "set",
			edit: "image: ghcr.io/example/openvm\nimage_tag: local\nconfig:\n  app_provers: 4\n  leaf_provers: 4\n  internal_provers: 2\n" +
				"  segment_memory: 15569256448\n  timeout_secs: 3600\n  shm_size_gb: 4\n",
			image: "ghcr.io/example/openvm", imageTag: "local",
			prover: ProverConfig{AppProvers: 4, LeafProvers: 4, InternalProvers: 2, SegmentMemory: 15569256448, TimeoutSecs: 3600, ShmSizeGB: 4},
		},
	} {
		cfg, err := Load(deploytest.WriteConfig(t, minimalConfig+tc.edit))
		if err != nil {
			t.Fatal(err)
		}
		// A tag names the image alone, so the volumes stay keyed on the release.
		if cfg.Image != tc.image || cfg.ImageTag != tc.imageTag || cfg.ZkvmVersion != "2.x.0-preview.2" || cfg.Prover != tc.prover {
			t.Errorf("%s: image %s:%s, version %s, prover %+v, want %s:%s, 2.x.0-preview.2, %+v",
				tc.name, cfg.Image, cfg.ImageTag, cfg.ZkvmVersion, cfg.Prover, tc.image, tc.imageTag, tc.prover)
		}
	}
}

// Each case replaces old with new in the valid base, or appends new when old is empty.
func TestLoadValidation(t *testing.T) {
	for _, tc := range []struct{ name, old, new, wantErr string }{
		{"wrong zkvm", "zkvm: openvm", "zkvm: zisk", "zkvm"},
		{"remote worker without ip", "    ip: 10.0.0.2\n", "", "workers[1].ip is required"},
		{"colliding advertised worker url", "", "  - ssh: user@10.0.0.3\n    ip: 10.0.0.2\n    gpu:\n      device_ids: [0]\n", "which another worker advertises"},
		{"overlapping device ids on one host", "", "  - ssh: user@10.0.0.1\n    gpu:\n      device_ids: [0]\n", "repeats gpu 0 on host"},
		{"two device ids", "device_ids: [0]", "device_ids: [0, 1]", "takes exactly one GPU"},
		{"device ids checked before the worker ip", "", "  - ssh: user@10.0.0.3\n    gpu:\n      device_ids: []\n", "workers[2].gpu.device_ids is required"},
		{"non positive app provers", "", "config:\n  app_provers: -1\n", "config.app_provers"},
		{"negative segment memory", "", "config:\n  segment_memory: -1\n", "config.segment_memory"},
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

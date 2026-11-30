package deploy

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigDefaultsAndValidate(t *testing.T) {
	cfg := Config{Zkvm: "zisk", ZkvmVersion: "1.2.0-alpha", Guests: []Guest{{ELF: "a.elf", VK: "a.vk"}}, Workers: []Worker{{GPU: GPU{DeviceIDs: []int{0}}}}}
	cfg.SetDefaults()

	if cfg.ImageRef() != "ghcr.io/han0110/provoor/zisk:1.2.0-alpha" {
		t.Errorf("ImageRef = %q", cfg.ImageRef())
	}

	if err := cfg.Validate("zisk"); err != nil {
		t.Errorf("Validate = %v", err)
	}

	for _, tc := range []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{"wrong zkvm", func(c *Config) { c.Zkvm = openvm }, "zkvm"},
		{"missing version", func(c *Config) { c.ZkvmVersion = "" }, "zkvm_version is required"},
		{"verbose out of range", func(c *Config) { c.Verbose = 3 }, "verbose"},
		{"no guests", func(c *Config) { c.Guests = nil }, "guest"},
		{"guest without elf", func(c *Config) { c.Guests[0].ELF = "" }, "guests[0].elf is required"},
		{"guest without vk", func(c *Config) { c.Guests[0].VK = "" }, "guests[0].vk is required"},
		{"no workers", func(c *Config) { c.Workers = nil }, "at least one worker is required"},
		{"worker without gpu", func(c *Config) { c.Workers = []Worker{{}} }, "workers[0].gpu.device_ids is required"},
		{"negative gpu id", func(c *Config) { c.Workers = []Worker{{GPU: GPU{DeviceIDs: []int{-1}}}} }, "non-negative"},
		{"repeated gpu id", func(c *Config) { c.Workers = []Worker{{GPU: GPU{DeviceIDs: []int{1, 1}}}} }, "repeats 1"},
		{"remote worker without coordinator ip", func(c *Config) { c.Workers = []Worker{{Node: Node{SSH: "b"}, GPU: GPU{DeviceIDs: []int{0}}}} }, "coordinator.ip is required"},
		{"sidecar without worker", func(c *Config) { c.Telemetry.Sidecars = []Sidecar{{SSH: "b", Kind: sidecarNode}} }, "runs no coordinator or worker"},
		{"unknown sidecar kind", func(c *Config) { c.Telemetry.Sidecars = []Sidecar{{Kind: "cadvisor"}} }, `kind "cadvisor"`},
		{"repeated sidecar", func(c *Config) { c.Telemetry.Sidecars = []Sidecar{{Kind: sidecarNode}, {Kind: sidecarNode}} }, "repeats"},
		// Two DCGM engines on one GPU conflict.
		{"repeated dcgm with another engine", func(c *Config) {
			c.Telemetry.Sidecars = []Sidecar{{Kind: sidecarDCGM}, {Kind: sidecarDCGM, NVHostEngine: hostEngine}}
		}, "repeats"},
		{"engine on a node exporter", func(c *Config) { c.Telemetry.Sidecars = []Sidecar{{Kind: sidecarNode, NVHostEngine: hostEngine}} }, "nv_hostengine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cfg
			c.Guests = []Guest{{ELF: "a.elf", VK: "a.vk"}}
			tc.mutate(&c)

			if err := c.Validate("zisk"); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Validate = %v, want mention of %q", err, tc.wantErr)
			}
		})
	}
}

func TestResolveSource(t *testing.T) {
	dir := t.TempDir()

	path := filepath.Join(dir, "guest.elf")
	if err := os.WriteFile(path, []byte("elf-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/release/guest.elf" {
			http.NotFound(w, r)

			return
		}

		_, _ = w.Write([]byte("elf-bytes"))
	}))
	defer server.Close()

	for _, source := range []string{path, server.URL + "/release/guest.elf"} {
		elf, err := ResolveSource(t.Context(), source)
		if err != nil || !bytes.Equal(elf, []byte("elf-bytes")) {
			t.Errorf("ResolveSource(%q) = %q, %v", source, elf, err)
		}
	}

	for _, source := range []string{filepath.Join(dir, "absent.elf"), server.URL + "/absent.elf"} {
		if _, err := ResolveSource(t.Context(), source); err == nil {
			t.Errorf("ResolveSource(%q) = nil, want an error", source)
		}
	}
}

func TestGuestELFName(t *testing.T) {
	for source, want := range map[string]string{
		"/guests/stateless-validator-ethrex-zisk-v1.0.0-alpha.elf":                    "stateless-validator-ethrex-zisk-v1.0.0-alpha",
		"https://example.com/download/stateless-validator-reth-openvm-v2.1.0-preview": "stateless-validator-reth-openvm-v2.1.0-preview",
		"https://example.com/guest.elf?token=abc":                                     "guest",
	} {
		if got := GuestELFName(source); got != want {
			t.Errorf("GuestELFName(%q) = %q, want %q", source, got, want)
		}
	}
}

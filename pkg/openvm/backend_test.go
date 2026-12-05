package openvm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/docker/docker/api/types/mount"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/deploy/deploytest"
	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/docker/dockertest"
)

// resolved sets programs of fixed bytes, so no test fetches a guest.
func resolved(cfg *Config) *Config {
	cfg.programs = nil
	for i, guest := range cfg.Guests {
		elf := []byte(guest.ELF)
		cfg.programs = append(cfg.programs, program{name: programName(elf), source: guest.ELF, elf: elf, verifyingKey: fmt.Appendf(nil, "vk-%d", i)})
	}

	return cfg
}

func TestServicesGolden(t *testing.T) {
	deploytest.ServicesGolden(t, "openvm", Load, resolved)
}

func TestServicesRejectUnknownGPU(t *testing.T) {
	cfg := resolved(minimal(t))
	facts := deploytest.Facts(cfg.Hosts())
	facts["user@10.0.0.2"] = docker.Facts{CPUs: 32, NUMANodes: 1, GPUs: []int{1}}

	_, err := cfg.Services(facts)
	if err == nil || !strings.Contains(err.Error(), "10.0.0.2") || !strings.Contains(err.Error(), "gpu 0") {
		t.Errorf("Services = %v, want an error that names host 10.0.0.2 and gpu 0", err)
	}
}

// artifactsDaemon plays the probe job over the verifying keys and a keygen job that derives the program of its
// PROGRAM_NAME, and counts the keygen runs of each program.
func artifactsDaemon(t *testing.T, cfg *Config, digests map[string]string, keygens map[string]int) *dockertest.Daemon {
	t.Helper()

	daemon := dockertest.New()
	daemon.OnRun(func(name string, _ []string) (int, string) {
		switch name {
		case keygenContainer + "-probe":
			var lines []string

			for _, entry := range cfg.programs {
				if digest, ok := digests[entry.name]; ok {
					lines = append(lines, entry.name+" "+digest)
				}
			}

			return 0, "image banner\n" + strings.Join(lines, "\n")
		case keygenContainer:
			config, host, files, _ := daemon.Created(name)

			i := slices.IndexFunc(cfg.programs, func(entry program) bool { return slices.Contains(config.Env, "PROGRAM_NAME="+entry.name) })
			if i < 0 {
				t.Errorf("keygen env %v names no program", config.Env)

				return 1, "no program"
			}

			entry := cfg.programs[i]
			keygens[entry.name]++

			artifacts := mount.Mount{Type: mount.TypeVolume, Source: "provoor-openvm-artifacts-2.x.0-preview.2", Target: artifactsDir}
			if !slices.Contains(host.Mounts, artifacts) {
				t.Errorf("keygen mounts = %+v, want the writable %+v", host.Mounts, artifacts)
			}

			if len(host.DeviceRequests) != 1 || host.DeviceRequests[0].Count != -1 {
				t.Errorf("keygen device requests = %+v, want all GPUs", host.DeviceRequests)
			}

			if !bytes.Equal(files[guestELFPath], entry.elf) {
				t.Errorf("keygen files = %v, want the guest ELF of %s at %s", slices.Collect(maps.Keys(files)), entry.name, guestELFPath)
			}

			digests[entry.name] = sha256Hex(entry.verifyingKey)

			return 0, "keygen done"
		}

		return 1, "unexpected container " + name
	})

	return daemon
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)

	return hex.EncodeToString(sum[:])
}

// The verifying key marks a complete keyset, so a failed keygen must not leave it.
func TestPrepareRemovesFailedKeyset(t *testing.T) {
	cfg := resolved(minimal(t))

	var cleanup string

	daemon := dockertest.New()
	daemon.OnRun(func(name string, cmd []string) (int, string) {
		switch {
		case name == keygenContainer+"-probe":
			return 0, ""
		case strings.HasPrefix(cmd[2], "rm -rf "):
			cleanup = cmd[2]

			return 0, ""
		}

		return 1, "keygen failed"
	})

	logger := slog.New(slog.DiscardHandler)
	if err := cfg.Prepare(context.Background(), logger, docker.New("user@10.0.0.1", daemon), docker.NewOutput(&bytes.Buffer{})); err == nil {
		t.Fatal("Prepare with a failed keygen = nil, want the error")
	}

	name := cfg.programs[0].name
	for _, path := range []string{artifactsDir + "/programs/" + name, artifactsDir + "/vk/" + name + ".app_vm_vk.bin"} {
		if !strings.Contains(cleanup, `"`+path+`"`) {
			t.Errorf("cleanup = %q, want it to remove %s", cleanup, path)
		}
	}
}

// Each case seeds the verifying key digests present before Prepare.
func TestPrepare(t *testing.T) {
	cfg := minimal(t)
	cfg.Guests = append(cfg.Guests, deploy.Guest{ELF: "/guests/b.elf", VK: "/guests/b.vk"})
	resolved(cfg)
	cfg.ImageTag = "local"
	a, b := cfg.programs[0].name, cfg.programs[1].name

	vkA, vkB, other := sha256Hex(cfg.programs[0].verifyingKey), sha256Hex(cfg.programs[1].verifyingKey), sha256Hex([]byte("other"))
	for _, tc := range []struct {
		name    string
		digests map[string]string
		keygens map[string]int
		wantErr bool
	}{
		{"none", map[string]string{}, map[string]int{a: 1, b: 1}, false},
		{"one", map[string]string{a: vkA}, map[string]int{b: 1}, false},
		{"all", map[string]string{a: vkA, b: vkB}, map[string]int{}, false},
		{"other digest", map[string]string{a: other, b: vkB}, map[string]int{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keygens := map[string]int{}
			daemon := artifactsDaemon(t, cfg, tc.digests, keygens)

			var out bytes.Buffer

			err := cfg.Prepare(context.Background(), slog.New(slog.NewTextHandler(&out, nil)), docker.New("user@10.0.0.1", daemon), docker.NewOutput(&out))
			if !maps.Equal(keygens, tc.keygens) {
				t.Errorf("Prepare ran keygen %v, want %v\n%s", keygens, tc.keygens, out.String())
			}

			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), other) || !strings.Contains(err.Error(), vkA) {
					t.Errorf("Prepare = %v, want an error with %s and %s", err, other, vkA)
				}

				return
			}

			if err != nil || !strings.Contains(out.String(), `msg="Keysets match the configured vk"`) {
				t.Fatalf("Prepare = %v, want each verifying key checked\n%s", err, out.String())
			}

			snapshot := daemon.Snapshot()
			if volume := snapshot["volume/provoor-openvm-artifacts-2.x.0-preview.2"]; volume[docker.Label] != string(role) {
				t.Errorf("artifacts volume labels = %v, want the openvm role", volume)
			}

			for key := range snapshot {
				if strings.HasPrefix(key, "container/") {
					t.Errorf("Prepare left %s", key)
				}
			}
		})
	}
}

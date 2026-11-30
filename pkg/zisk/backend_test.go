package zisk

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/docker/docker/api/types/mount"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/deploy/deploytest"
	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/docker/dockertest"
)

// resolved sets guests of fixed bytes, so no test fetches a guest.
func resolved(cfg *Config) *Config {
	cfg.guests = nil
	for i, guest := range cfg.Guests {
		cfg.guests = append(cfg.guests, resolvedGuest{name: deploy.GuestELFName(guest.ELF), elf: []byte(guest.ELF), verifyingKey: fmt.Appendf(nil, "vk-%d", i)})
	}

	return cfg
}

func TestServicesGolden(t *testing.T) {
	deploytest.ServicesGolden(t, "zisk", Load, resolved)
}

func TestServicesRejectUnknownGPU(t *testing.T) {
	cfg := resolved(minimal(t))
	facts := deploytest.Facts(cfg.Hosts())
	facts["user@10.0.0.2"] = docker.Facts{CPUs: 32, NUMANodes: 1, GPUs: []int{0}}

	_, err := cfg.Services(facts)
	if err == nil || !strings.Contains(err.Error(), "10.0.0.2") || !strings.Contains(err.Error(), "gpu 1") {
		t.Errorf("Services = %v, want an error that names host 10.0.0.2 and gpu 1", err)
	}
}

func TestPrepareRunsKeySetupWithoutMarker(t *testing.T) {
	cfg := minimal(t)
	cfg.Guests = append(cfg.Guests, deploy.Guest{ELF: "/guests/b.elf", VK: "/guests/b.vk"})
	resolved(cfg)
	cfg.ImageTag = "local"
	worker := cfg.Workers[1]
	provingKey := mount.Mount{Type: mount.TypeVolume, Source: "provoor-zisk-proving-key-1.2.0-alpha", Target: provingKeyDir}
	cache := mount.Mount{Type: mount.TypeVolume, Source: "provoor-zisk-cache-1.2.0-alpha", Target: cacheDir}

	for _, tc := range []struct {
		answer         string
		setups         int
		wantProbeError bool
	}{
		{answer: "missing", setups: 1},
		{answer: "present", setups: 0},
		{answer: "denied", wantProbeError: true},
	} {
		t.Run(tc.answer, func(t *testing.T) {
			daemon := dockertest.New()
			setups := 0

			var compiled [][]byte

			daemon.OnRun(func(name string, _ []string) (int, string) {
				_, host, files, _ := daemon.Created(name)
				switch name {
				case setupContainer + "-probe":
					return 0, "image banner\n" + tc.answer
				case setupContainer:
					setups++

					if !slices.Contains(host.Mounts, provingKey) {
						t.Errorf("setup mounts = %+v, want %+v", host.Mounts, provingKey)
					}
				case programSetupContainer:
					compiled = append(compiled, files[guestELFPath], files[guestVKPath])

					if !slices.Contains(host.Mounts, provingKey) || !slices.Contains(host.Mounts, cache) {
						t.Errorf("program setup mounts = %+v, want %+v and %+v", host.Mounts, provingKey, cache)
					}
				default:
					return 1, "unexpected container " + name
				}

				if len(host.DeviceRequests) != 1 || !slices.Equal(host.DeviceRequests[0].DeviceIDs, []string{"0", "1"}) {
					t.Errorf("%s device requests = %+v, want the gpus 0 and 1 of the worker", name, host.DeviceRequests)
				}

				return 0, "done"
			})

			var out bytes.Buffer

			err := cfg.Prepare(context.Background(), slog.New(slog.NewTextHandler(&out, nil)), docker.New(worker.SSH, daemon), docker.NewOutput(&out))
			if setups != tc.setups {
				t.Errorf("Prepare ran the key setup %d times, want %d\n%s", setups, tc.setups, out.String())
			}

			if tc.wantProbeError {
				if err == nil || !strings.Contains(err.Error(), "worker_1-gpu_0_1") || len(compiled) != 0 {
					t.Errorf("Prepare = %v after compiling %d files, want an error that names worker_1-gpu_0_1 and no setup", err, len(compiled))
				}

				return
			}

			if err != nil {
				t.Fatalf("Prepare = %v\n%s", err, out.String())
			}

			if want := [][]byte{[]byte("/guests/a.elf"), []byte("vk-0"), []byte("/guests/b.elf"), []byte("vk-1")}; !slices.EqualFunc(compiled, want, bytes.Equal) {
				t.Errorf("Prepare compiled %q, want %q", compiled, want)
			}

			if labels := daemon.Snapshot()["volume/"+provingKey.Source]; labels[docker.Label] != string(role) {
				t.Errorf("proving key volume labels = %v, want the zisk role", labels)
			}
		})
	}
}

func TestPrepareSkipsHostWithoutWorker(t *testing.T) {
	cfg := resolved(minimal(t))
	daemon := dockertest.New()
	daemon.OnRun(func(name string, _ []string) (int, string) {
		t.Errorf("Prepare ran %s on a host without a worker", name)

		return 1, ""
	})

	if err := cfg.Prepare(context.Background(), slog.New(slog.DiscardHandler), docker.New("user@203.0.113.9", daemon), docker.NewOutput(&bytes.Buffer{})); err != nil {
		t.Errorf("Prepare = %v", err)
	}
}

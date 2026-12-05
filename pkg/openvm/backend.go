package openvm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
)

const (
	coordinatorReadyTimeout = 120 * time.Second
	// A worker compiles each loadout program, minutes each, before it binds its socket.
	workerReadyTimeout = 900 * time.Second
	cleanupTimeout     = 30 * time.Second
)

var _ deploy.Backend = (*Config)(nil)

// Containers names the coordinator and the worker containers.
func (cfg *Config) Containers() []deploy.Deployed {
	deployed := make([]deploy.Deployed, 0, 1+len(cfg.Workers))

	deployed = append(deployed, deploy.Deployed{
		Host: cfg.Coordinator.SSH, Name: coordinatorContainer, Label: deploy.CoordinatorName, Volumes: []string{artifactsVolume(cfg.ZkvmVersion)},
	})
	for i, worker := range cfg.Workers {
		deployed = append(deployed, deploy.Deployed{
			Host: worker.SSH, Name: workerContainer(deviceID(worker)), Label: deploy.WorkerName(i, worker.GPU),
			Volumes: []string{artifactsVolume(cfg.ZkvmVersion), rvrCacheVolume(cfg.ZkvmVersion)},
		})
	}

	return deployed
}

// Resolve reads each guest ELF and verifying key. It rejects two guests of one ELF, whose keysets would
// collide.
func (cfg *Config) Resolve(ctx context.Context) error {
	programs := make([]program, 0, len(cfg.Guests))
	seen := map[string]string{}

	for i, guest := range cfg.Guests {
		elf, verifyingKey, err := deploy.ResolveGuest(ctx, guest)
		if err != nil {
			return fmt.Errorf("resolving guests[%d]: %w", i, err)
		}

		name := programName(elf)
		if prior, ok := seen[name]; ok {
			return fmt.Errorf("guests[%d].elf %s duplicates %s, both hash to %s, remove one of the guests", i, guest.ELF, prior, name)
		}

		seen[name] = guest.ELF
		programs = append(programs, program{name: name, source: guest.ELF, elf: elf, verifyingKey: verifyingKey})
	}

	cfg.programs = programs

	return nil
}

// Prepare derives and checks the keysets of a host. Keygen is deterministic, so no bytes cross hosts, and
// the coordinator host needs the keysets too, since the manager serves the verifying key of each program.
func (cfg *Config) Prepare(ctx context.Context, logger *slog.Logger, host *docker.Host, out *docker.Output) error {
	node := docker.HostName(host.SSH)
	logger = logger.With(slog.String("volume", artifactsVolume(cfg.ZkvmVersion)))

	digests, err := cfg.verifyingKeyDigests(ctx, host)
	if err != nil {
		return err
	}

	keygens := 0

	for i := range cfg.programs {
		if _, ok := digests[cfg.programs[i].name]; ok {
			continue
		}

		err = cfg.runKeygen(ctx, logger, host, &cfg.programs[i], out)
		if err != nil {
			return err
		}

		keygens++
	}

	if keygens == 0 {
		logger.Info("Keysets already in volume")
	} else if digests, err = cfg.verifyingKeyDigests(ctx, host); err != nil {
		return err
	}
	// A mismatch means the vk does not belong to the ELF, or the image derives another keyset.
	for _, entry := range cfg.programs {
		configured := sha256.Sum256(entry.verifyingKey)
		if want := hex.EncodeToString(configured[:]); digests[entry.name] != want {
			return fmt.Errorf("program %s on %s derived a verifying key of sha256 %q, the vk configured for %s hashes to %s",
				entry.name, node, digests[entry.name], entry.source, want)
		}
	}

	logger.Info("Keysets match the configured vk")

	return nil
}

// Keygen moves the verifying key last, so its presence marks a complete keyset.
func (cfg *Config) verifyingKeyDigests(ctx context.Context, host *docker.Host) (map[string]string, error) {
	names := make([]string, len(cfg.programs))
	for i, entry := range cfg.programs {
		names[i] = entry.name
	}

	script := fmt.Sprintf(
		`set -e; for name in %s; do vk="%s/vk/${name}.app_vm_vk.bin"; [ -e "${vk}" ] || continue; digest=$(sha256sum < "${vk}"); echo "${name} ${digest%%%% *}"; done`,
		strings.Join(names, " "), artifactsDir)

	var output bytes.Buffer

	probe := artifactsShellSpec(cfg, keygenContainer+"-probe", script, true)
	if err := host.Run(ctx, &probe, &output); err != nil {
		return nil, fmt.Errorf("probing keysets on %s: %w", docker.HostName(host.SSH), err)
	}

	digests := map[string]string{}

	for line := range strings.Lines(output.String()) {
		if fields := strings.Fields(line); len(fields) == 2 {
			digests[fields[0]] = fields[1]
		}
	}

	return digests, nil
}

// A failed keygen removes the verifying key and the partial program directory, so the next up retries it.
// Keygen writes the shared proving keys only after it succeeds.
func (cfg *Config) runKeygen(ctx context.Context, logger *slog.Logger, host *docker.Host, entry *program, out *docker.Output) error {
	node := docker.HostName(host.SSH)
	logger = logger.With(slog.String("program", entry.name))
	logger.Info("Deriving keyset, this takes minutes on the GPU")

	keygen := keygenSpec(cfg, entry)
	if err := deploy.RunJob(ctx, host, &keygen, node, out); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()

		cleanup := artifactsShellSpec(cfg, keygenContainer, fmt.Sprintf(`rm -rf "%[1]s/vk/%[2]s.app_vm_vk.bin" "%[1]s/programs/%[2]s"`, artifactsDir, entry.name), false)
		_ = host.Run(cleanupCtx, &cleanup, io.Discard)

		return fmt.Errorf("keygen for %s on %s: %w", entry.name, node, err)
	}

	logger.Info("Keyset ready")

	return nil
}

// Services returns the coordinator and the workers. It refuses a worker GPU that the host lacks.
// A worker registers at launch but binds its socket after the build, so its ready line gates it.
func (cfg *Config) Services(facts map[string]docker.Facts) ([]deploy.Service, error) {
	if len(cfg.programs) != len(cfg.Guests) {
		panic("openvm services need the guests resolved first")
	}

	loadout := edgePrograms(cfg.programs)
	services := make([]deploy.Service, 0, 1+len(cfg.Workers))
	services = append(services, deploy.Service{
		Host: cfg.Coordinator.SSH, Label: deploy.CoordinatorName, Container: coordinatorSpec(cfg, loadout),
		Ports: []int{apiPort}, Ready: docker.Probe{Ports: []int{apiPort}}, Timeout: coordinatorReadyTimeout,
	})

	hostWorkers := map[string]int{}
	for _, worker := range cfg.Workers {
		hostWorkers[worker.SSH]++
	}

	positions := map[string]int{}

	for i, worker := range cfg.Workers {
		hostFacts, node, count := facts[worker.SSH], docker.HostName(worker.SSH), hostWorkers[worker.SSH]
		if !slices.Contains(hostFacts.GPUs, deviceID(worker)) {
			return nil, fmt.Errorf("workers[%d].gpu.device_ids lists gpu %d, but host %s has the GPUs %v, fix the key",
				i, deviceID(worker), node, hostFacts.GPUs)
		}

		if hostFacts.CPUs < count {
			return nil, fmt.Errorf("%d CPUs on %s cannot be split across %d workers, list fewer workers for this host", hostFacts.CPUs, node, count)
		}

		cpuset := cpusetCPUs(positions[worker.SSH], count, hostFacts.CPUs)
		positions[worker.SSH]++
		services = append(services, deploy.Service{
			Host: worker.SSH, Label: deploy.WorkerName(i, worker.GPU), Container: workerSpec(cfg, worker, i, cpuset, loadout),
			Ports: []int{workerPortBase + deviceID(worker)}, Ready: docker.Probe{LogLine: workerReadyLine}, Timeout: workerReadyTimeout,
		})
	}

	return services, nil
}

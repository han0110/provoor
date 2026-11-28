package openvm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/han0110/provoor/internal/deploy"
	"github.com/han0110/provoor/internal/docker"
)

const (
	coordinatorReadyTimeout = 120 * time.Second
	// A worker compiles each loadout program, minutes each, before it binds its socket.
	workerReadyTimeout = 900 * time.Second
	cleanupTimeout     = 30 * time.Second
)

var _ deploy.Backend = (*Config)(nil)

func (cfg *Config) Containers() []deploy.Deployed {
	deployed := []deploy.Deployed{{Host: cfg.Coordinator.SSH, Name: coordinatorContainer, Label: deploy.CoordinatorName}}
	for i, worker := range cfg.Workers {
		deployed = append(deployed, deploy.Deployed{Host: worker.SSH, Name: workerContainer(deviceID(worker)), Label: deploy.WorkerName(i, worker.GPU)})
	}
	return deployed
}

// Resolve rejects two guests of one ELF, whose keysets would collide.
func (cfg *Config) Resolve(ctx context.Context) error {
	programs := make([]program, 0, len(cfg.Guests))
	seen := map[string]string{}
	for _, guest := range cfg.Guests {
		elf, verifyingKey, err := deploy.ResolveGuest(ctx, guest)
		if err != nil {
			return err
		}
		name := programName(elf)
		if prior, ok := seen[name]; ok {
			return fmt.Errorf("guest %s duplicates %s, both hash to %s", guest.ELF, prior, name)
		}
		seen[name] = guest.ELF
		programs = append(programs, program{name: name, source: guest.ELF, elf: elf, verifyingKey: verifyingKey})
	}
	cfg.programs = programs
	return nil
}

// Keygen is deterministic, so each host derives the same artifacts and no bytes cross hosts.
// The coordinator host needs them too, since the manager serves each baseline as the verifying key.
func (cfg *Config) Prepare(ctx context.Context, host *docker.Host, out *deploy.Output) error {
	node := docker.HostName(host.SSH)
	digests, err := cfg.baselineDigests(ctx, host)
	if err != nil {
		return err
	}
	keygens := 0
	for _, entry := range cfg.programs {
		if _, ok := digests[entry.name]; ok {
			continue
		}
		if err := cfg.runKeygen(ctx, host, entry, out); err != nil {
			return err
		}
		keygens++
	}
	if keygens == 0 {
		out.Printf("[%s] all keysets already in volume %s", node, artifactsVolume(cfg.ZkvmVersion))
	} else if digests, err = cfg.baselineDigests(ctx, host); err != nil {
		return err
	}
	// A mismatch means the vk does not belong to the ELF, or the image derives another keyset.
	for _, entry := range cfg.programs {
		configured := sha256.Sum256(entry.verifyingKey)
		if want := hex.EncodeToString(configured[:]); digests[entry.name] != want {
			return fmt.Errorf("program %s on %s derived a baseline of sha256 %q, the vk configured for %s hashes to %s",
				entry.name, node, digests[entry.name], entry.source, want)
		}
	}
	out.Printf("[%s] every keyset matches its configured vk", node)
	return nil
}

// Keygen moves baseline.bin last, so its presence marks a complete keyset.
func (cfg *Config) baselineDigests(ctx context.Context, host *docker.Host) (map[string]string, error) {
	names := make([]string, len(cfg.programs))
	for i, entry := range cfg.programs {
		names[i] = entry.name
	}
	script := fmt.Sprintf(
		`set -e; for name in %s; do baseline="%s/programs/${name}/%d/baseline.bin"; [ -e "${baseline}" ] || continue; digest=$(sha256sum < "${baseline}"); echo "${name} ${digest%%%% *}"; done`,
		strings.Join(names, " "), artifactsDir, programVersion)
	var output bytes.Buffer
	if err := host.Run(ctx, artifactsShellSpec(cfg, keygenContainer+"-probe", script, true), &output); err != nil {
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

// A failed keygen removes the partial program directory, so the next up retries it.
// Keygen writes the shared proving keys only after it succeeds.
func (cfg *Config) runKeygen(ctx context.Context, host *docker.Host, entry program, out *deploy.Output) error {
	node := docker.HostName(host.SSH)
	out.Printf("[%s] deriving keyset for %s, minutes on GPU...", node, entry.name)
	if err := deploy.RunJob(ctx, host, keygenSpec(cfg, entry), node, out); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		cleanup := fmt.Sprintf(`rm -rf "%s/programs/%s"`, artifactsDir, entry.name)
		_ = host.Run(cleanupCtx, artifactsShellSpec(cfg, keygenContainer, cleanup, false), io.Discard)
		return fmt.Errorf("keygen for %s on %s: %w", entry.name, node, err)
	}
	out.Printf("[%s] keyset ready for %s", node, entry.name)
	return nil
}

// A worker registers at launch but binds its socket after the build, so its ready line gates it.
func (cfg *Config) Services(facts map[string]docker.Facts) (deploy.Service, []deploy.Service, error) {
	if len(cfg.programs) != len(cfg.Guests) {
		panic("openvm services need the guests resolved first")
	}
	loadout := edgePrograms(cfg.programs)
	coordinator := deploy.Service{
		Host: cfg.Coordinator.SSH, Label: deploy.CoordinatorName, Container: coordinatorSpec(cfg, loadout),
		Ports: []int{apiPort}, Ready: docker.Probe{Ports: []int{apiPort}}, Timeout: coordinatorReadyTimeout,
	}
	hostWorkers := map[string]int{}
	for _, worker := range cfg.Workers {
		hostWorkers[worker.SSH]++
	}
	positions := map[string]int{}
	workers := make([]deploy.Service, len(cfg.Workers))
	for i, worker := range cfg.Workers {
		hostFacts, node, count := facts[worker.SSH], docker.HostName(worker.SSH), hostWorkers[worker.SSH]
		if !slices.Contains(hostFacts.GPUs, deviceID(worker)) {
			return deploy.Service{}, nil, fmt.Errorf("host %s has no gpu %d, it has %v", node, deviceID(worker), hostFacts.GPUs)
		}
		if hostFacts.CPUs < count {
			return deploy.Service{}, nil, fmt.Errorf("%d CPUs on %s cannot be split across %d workers", hostFacts.CPUs, node, count)
		}
		cpuset := cpusetCPUs(positions[worker.SSH], count, hostFacts.CPUs)
		positions[worker.SSH]++
		workers[i] = deploy.Service{
			Host: worker.SSH, Label: deploy.WorkerName(i, worker.GPU), Container: workerSpec(cfg, worker, i, cpuset, loadout),
			Ports: []int{workerPortBase + deviceID(worker)}, Ready: docker.Probe{LogLine: workerReadyLine}, Timeout: workerReadyTimeout,
		}
	}
	return coordinator, workers, nil
}

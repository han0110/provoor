package zisk

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/han0110/provoor/internal/deploy"
	"github.com/han0110/provoor/internal/docker"
)

const (
	coordinatorReadyTimeout = 120 * time.Second
	// A worker initialises its GPUs before it dials in.
	registrationTimeout = 300 * time.Second
)

var _ deploy.Backend = (*Config)(nil)

type resolvedGuest struct {
	name         string
	elf          []byte
	verifyingKey []byte
}

func (cfg *Config) Containers() []deploy.Deployed {
	deployed := []deploy.Deployed{{Host: cfg.Coordinator.SSH, Name: coordinatorContainer, Label: deploy.CoordinatorName}}
	for i, worker := range cfg.Workers {
		deployed = append(deployed, deploy.Deployed{Host: worker.SSH, Name: workerContainer, Label: deploy.WorkerName(i, worker.GPU)})
	}
	return deployed
}

func (cfg *Config) Resolve(ctx context.Context) error {
	guests := make([]resolvedGuest, len(cfg.Guests))
	for i, guest := range cfg.Guests {
		name := deploy.GuestELFName(guest.ELF)
		elf, verifyingKey, err := deploy.ResolveGuest(ctx, guest)
		if err != nil {
			return fmt.Errorf("resolving guest %s: %w", name, err)
		}
		guests[i] = resolvedGuest{name: name, elf: elf, verifyingKey: verifyingKey}
	}
	cfg.guests = guests
	return nil
}

// Prepare caches each guest, so the first setup of a forwarder is a cache hit.
// The guests of one host run in turn, since a setup takes the whole device.
func (cfg *Config) Prepare(ctx context.Context, host *docker.Host, out *deploy.Output) error {
	if len(cfg.guests) != len(cfg.Guests) {
		panic("zisk prepare needs the guests resolved first")
	}
	i := slices.IndexFunc(cfg.Workers, func(worker deploy.Worker) bool { return worker.SSH == host.SSH })
	if i < 0 {
		return nil
	}
	worker, name := cfg.Workers[i], deploy.WorkerName(i, cfg.Workers[i].GPU)
	if err := cfg.ensureProvingKey(ctx, host, worker.GPU, name, out); err != nil {
		return err
	}
	for _, guest := range cfg.guests {
		out.Printf("[%s] compiling guest %s...", name, guest.name)
		if err := deploy.RunJob(ctx, host, programSetupSpec(cfg, worker.GPU, guest.elf, guest.verifyingKey), name, out); err != nil {
			return fmt.Errorf("compiling guest %s on %s: %w", guest.name, name, err)
		}
		out.Printf("[%s] guest %s cached", name, guest.name)
	}
	return nil
}

// setup.sh writes setupMarker last, so a partial setup runs again.
func (cfg *Config) ensureProvingKey(ctx context.Context, host *docker.Host, gpu deploy.GPU, name string, out *deploy.Output) error {
	volume := provingKeyVolume(cfg.ZkvmVersion)
	var probe bytes.Buffer
	if err := host.Run(ctx, markerProbeSpec(cfg), &probe); err != nil {
		return fmt.Errorf("probing the proving key on %s: %w", name, err)
	}
	lines := strings.Split(strings.TrimSpace(probe.String()), "\n")
	switch answer := lines[len(lines)-1]; answer {
	case "present":
		out.Printf("[%s] proving key already in volume %s", name, volume)
		return nil
	case "missing":
	default:
		return fmt.Errorf("probing the proving key on %s printed %q", name, answer)
	}
	out.Printf("[%s] setting up proving key into volume %s...", name, volume)
	if err := deploy.RunJob(ctx, host, setupSpec(cfg, gpu), name, out); err != nil {
		return fmt.Errorf("proving key setup on %s: %w", name, err)
	}
	out.Printf("[%s] proving key ready in volume %s", name, volume)
	return nil
}

func (cfg *Config) Services(facts map[string]docker.Facts) (deploy.Service, []deploy.Service, error) {
	ports := []int{apiPort, clusterPort, coordinatorRestartPort}
	coordinator := deploy.Service{
		Host: cfg.Coordinator.SSH, Label: deploy.CoordinatorName, Container: coordinatorSpec(cfg),
		Ports: ports, Ready: docker.Probe{Ports: ports}, Timeout: coordinatorReadyTimeout,
	}
	workers := make([]deploy.Service, len(cfg.Workers))
	for i, worker := range cfg.Workers {
		hostFacts, name := facts[worker.SSH], deploy.WorkerName(i, worker.GPU)
		for _, id := range worker.GPU.DeviceIDs {
			if !slices.Contains(hostFacts.GPUs, id) {
				return deploy.Service{}, nil, fmt.Errorf("host %s has no gpu %d, it has %v", docker.HostName(worker.SSH), id, hostFacts.GPUs)
			}
		}
		workers[i] = deploy.Service{
			Host: worker.SSH, Label: name, Container: workerSpec(cfg, worker, name, hostFacts.NUMANodes),
			Ports: []int{workerHealthPort}, Ready: docker.Probe{LogLine: registrationLine}, Timeout: registrationTimeout,
		}
	}
	return coordinator, workers, nil
}

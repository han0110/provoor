package zisk

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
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

// Containers names the coordinator and the worker containers.
func (cfg *Config) Containers() []deploy.Deployed {
	deployed := make([]deploy.Deployed, 0, 1+len(cfg.Workers))

	deployed = append(deployed, deploy.Deployed{
		Host: cfg.Coordinator.SSH, Name: coordinatorContainer, Label: deploy.CoordinatorName, Volumes: []string{cacheVolume(cfg.ZkvmVersion)},
	})
	for i, worker := range cfg.Workers {
		deployed = append(deployed, deploy.Deployed{
			Host: worker.SSH, Name: workerContainer, Label: deploy.WorkerName(i, worker.GPU),
			Volumes: []string{provingKeyVolume(cfg.ZkvmVersion), cacheVolume(cfg.ZkvmVersion)},
		})
	}

	return deployed
}

// Resolve reads each guest ELF and verifying key.
func (cfg *Config) Resolve(ctx context.Context) error {
	guests := make([]resolvedGuest, len(cfg.Guests))
	for i, guest := range cfg.Guests {
		name := deploy.GuestELFName(guest.ELF)

		elf, verifyingKey, err := deploy.ResolveGuest(ctx, guest)
		if err != nil {
			return fmt.Errorf("resolving guests[%d] %s: %w", i, name, err)
		}

		guests[i] = resolvedGuest{name: name, elf: elf, verifyingKey: verifyingKey}
	}

	cfg.guests = guests

	return nil
}

// Prepare sets up the proving key of a worker host and caches each guest, so the first setup of a
// forwarder is a cache hit. The guests of one host run in turn, since a setup takes the whole device.
func (cfg *Config) Prepare(ctx context.Context, logger *slog.Logger, host *docker.Host, out *docker.Output) error {
	if len(cfg.guests) != len(cfg.Guests) {
		panic("zisk prepare needs the guests resolved first")
	}

	i := slices.IndexFunc(cfg.Workers, func(worker deploy.Worker) bool { return worker.SSH == host.SSH })
	if i < 0 {
		return nil
	}

	worker, name := cfg.Workers[i], deploy.WorkerName(i, cfg.Workers[i].GPU)
	logger = logger.With(slog.String("service", name))

	if err := cfg.ensureProvingKey(ctx, logger, host, worker.GPU, name, out); err != nil {
		return err
	}

	for _, guest := range cfg.guests {
		logger.Info("Compiling guest", slog.String("guest", guest.name))

		job := programSetupSpec(cfg, worker.GPU, guest.elf, guest.verifyingKey)
		if err := deploy.RunJob(ctx, host, &job, name, out); err != nil {
			return fmt.Errorf("compiling guest %s on %s: %w", guest.name, name, err)
		}

		logger.Info("Guest cached", slog.String("guest", guest.name))
	}

	return nil
}

// setup.sh writes setupMarker last, so a partial setup runs again.
func (cfg *Config) ensureProvingKey(ctx context.Context, logger *slog.Logger, host *docker.Host, gpu deploy.GPU, name string, out *docker.Output) error {
	logger = logger.With(slog.String("volume", provingKeyVolume(cfg.ZkvmVersion)))

	var probe bytes.Buffer

	markerProbe := markerProbeSpec(cfg)
	if err := host.Run(ctx, &markerProbe, &probe); err != nil {
		return fmt.Errorf("probing the proving key on %s: %w", name, err)
	}

	lines := strings.Split(strings.TrimSpace(probe.String()), "\n")
	switch answer := lines[len(lines)-1]; answer {
	case "present":
		logger.Info("Proving key already in volume")

		return nil
	case "missing":
	default:
		return fmt.Errorf("probing the proving key on %s printed %q", name, answer)
	}

	logger.Info("Setting up proving key")

	setup := setupSpec(cfg, gpu)
	if err := deploy.RunJob(ctx, host, &setup, name, out); err != nil {
		return fmt.Errorf("proving key setup on %s: %w", name, err)
	}

	logger.Info("Proving key ready")

	return nil
}

// Services returns the coordinator and the workers. It refuses a worker GPU that the host lacks.
func (cfg *Config) Services(facts map[string]docker.Facts) ([]deploy.Service, error) {
	ports := []int{apiPort, clusterPort, coordinatorRestartPort}
	services := make([]deploy.Service, 0, 1+len(cfg.Workers))
	services = append(services, deploy.Service{
		Host: cfg.Coordinator.SSH, Label: deploy.CoordinatorName, Container: coordinatorSpec(cfg),
		Ports: ports, Ready: docker.Probe{Ports: ports}, Timeout: coordinatorReadyTimeout,
	})

	for i, worker := range cfg.Workers {
		hostFacts, name := facts[worker.SSH], deploy.WorkerName(i, worker.GPU)
		for _, id := range worker.GPU.DeviceIDs {
			if !slices.Contains(hostFacts.GPUs, id) {
				return nil, fmt.Errorf("workers[%d].gpu.device_ids lists gpu %d, but host %s has the GPUs %v, fix the key",
					i, id, docker.HostName(worker.SSH), hostFacts.GPUs)
			}
		}

		services = append(services, deploy.Service{
			Host: worker.SSH, Label: name, Container: workerSpec(cfg, worker, name, hostFacts.NUMANodes),
			Ports: []int{workerHealthPort}, Ready: docker.Probe{LogLine: registrationLine}, Timeout: registrationTimeout,
		})
	}

	return services, nil
}

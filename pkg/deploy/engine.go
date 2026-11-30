// Package deploy holds the shared cluster configuration, the engine of up, down, ps, and logs,
// and the sidecars.
package deploy

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/api/types/container"
	"golang.org/x/sync/errgroup"

	"github.com/han0110/provoor/pkg/docker"
)

// Service is one long-running container of the cluster and the probe of its readiness.
type Service struct {
	Host      string // SSH destination
	Label     string // name in the log
	Container docker.Container
	Ports     []int // host ports that must be free before a create
	Ready     docker.Probe
	Timeout   time.Duration
}

// Deployed names one container of the cluster. Label is the name in the log and the dump files, and Volumes
// are the named volumes that the container mounts.
type Deployed struct {
	Host, Name, Label string
	Volumes           []string
}

// Backend is one zkVM. Each method but Resolve, Prepare, and Services reads the configuration alone.
type Backend interface {
	Base() *Config
	Containers() []Deployed // the coordinator, then the workers, from the configuration alone
	// Resolve runs before Up dials a host, so a bad input fails before any change.
	Resolve(ctx context.Context) error
	Prepare(ctx context.Context, logger *slog.Logger, host *docker.Host, out *docker.Output) error
	// Services returns the coordinator, then the workers.
	Services(facts map[string]docker.Facts) ([]Service, error)
}

// Engine deploys, removes, lists, and reads a cluster on the Docker daemons that dial reaches.
type Engine struct {
	logger        *slog.Logger
	dial          func(ctx context.Context, ssh string) (*docker.Host, error)
	sidecarStable time.Duration
}

// NewEngine returns an Engine that logs its progress to logger and reaches each host with dial.
func NewEngine(logger *slog.Logger, dial func(ctx context.Context, ssh string) (*docker.Host, error)) *Engine {
	return &Engine{
		logger:        logger.With(slog.String("component", "deploy")),
		dial:          dial,
		sidecarStable: sidecarStable,
	}
}

// Up deploys the cluster of b and waits until each service is ready. The relayed output of the setup jobs
// goes to w. A failed Up removes the containers that it created and keeps the volumes as a cache.
func (e *Engine) Up(ctx context.Context, b Backend, w io.Writer) error {
	if err := b.Resolve(ctx); err != nil {
		return err
	}

	hosts, err := e.connect(ctx, destinations(b))
	if err != nil {
		return err
	}
	defer closeAll(hosts)

	err = e.deploy(ctx, hosts, b, w)
	if err != nil {
		return errors.Join(err, rollback(ctx, hosts))
	}

	return nil
}

func (e *Engine) deploy(ctx context.Context, hosts []*docker.Host, b Backend, w io.Writer) error {
	sidecars := sidecarServices(b.Base().Telemetry, e.sidecarStable)

	stale, err := e.pullAndCheck(ctx, hosts, b, sidecars)
	if err != nil {
		return err
	}

	facts, err := e.facts(ctx, hosts, b.Base(), stale)
	if err != nil {
		return err
	}

	services, prepare, err := plan(ctx, hosts, b, facts)
	if err != nil {
		return err
	}

	if err := e.prepare(ctx, hosts, prepare, b, docker.NewOutput(w)); err != nil {
		return err
	}

	bySSH := byDestination(hosts)

	if err := e.startServices(ctx, bySSH, services); err != nil {
		return err
	}

	e.startSidecars(ctx, bySSH, sidecars)

	if err := ctx.Err(); err != nil {
		return err
	}

	e.logger.Info("Cluster ready",
		slog.String("host", docker.HostName(services[0].Host)),
		slog.Int("workers", len(services)-1),
	)

	return nil
}

// connect refuses two destinations that reach one daemon.
func (e *Engine) connect(ctx context.Context, destinations []string) ([]*docker.Host, error) {
	hosts := make([]*docker.Host, len(destinations))
	ids := make([]string, len(destinations))

	err := parallel(ctx, len(destinations), func(ctx context.Context, i int) error {
		host, err := e.dial(ctx, destinations[i])
		if err != nil {
			return err
		}

		hosts[i] = host
		ids[i], err = host.DaemonID(ctx)

		return err
	})
	for i := range ids {
		if j := slices.Index(ids[:i], ids[i]); err == nil && j >= 0 {
			err = fmt.Errorf("%s and %s reach one docker daemon, name each host by one ssh destination", cmp.Or(destinations[j], docker.HostName(destinations[j])), cmp.Or(destinations[i], docker.HostName(destinations[i])))
		}
	}

	if err != nil {
		closeAll(hosts)

		return nil, err
	}

	return hosts, nil
}

// pullAndCheck returns the stale containers of each host. It refuses a host with a foreign container under
// a name of the cluster or with a container of another cluster.
func (e *Engine) pullAndCheck(ctx context.Context, hosts []*docker.Host, b Backend, sidecars []Service) ([][]string, error) {
	names := map[string][]string{}
	for _, deployed := range withSidecars(b, sidecars) {
		names[deployed.Host] = append(names[deployed.Host], deployed.Name)
	}

	cfg := b.Base()
	ref := cfg.ImageRef()
	stale := make([][]string, len(hosts))

	err := parallel(ctx, len(hosts), func(ctx context.Context, i int) error {
		e.logger.Info("Pulling image", slog.String("host", docker.HostName(hosts[i].SSH)), slog.String("image", ref))

		if err := hosts[i].Pull(ctx, ref); err != nil {
			return err
		}

		var err error

		stale[i], err = hosts[i].Check(ctx, docker.Role(cfg.Zkvm), names[hosts[i].SSH])

		return err
	})

	return stale, err
}

// facts removes the stale containers of each host before it reads the facts of the host.
func (e *Engine) facts(ctx context.Context, hosts []*docker.Host, cfg *Config, stale [][]string) ([]docker.Facts, error) {
	gpuHosts := cfg.Hosts()[1:]
	if cfg.Zkvm == "openvm" {
		gpuHosts = cfg.Hosts()
	}

	facts := make([]docker.Facts, len(hosts))

	err := parallel(ctx, len(hosts), func(ctx context.Context, i int) error {
		// Without its stale container, a port in the facts belongs to a foreign process,
		// and the GPUs are free for the setup.
		if err := e.removeStale(ctx, hosts[i], stale[i]); err != nil {
			return err
		}

		var err error

		facts[i], err = hosts[i].Facts(ctx, cfg.ImageRef(), slices.Contains(gpuHosts, hosts[i].SSH))

		return err
	})

	return facts, err
}

func (e *Engine) removeStale(ctx context.Context, host *docker.Host, stale []string) error {
	for _, name := range stale {
		e.logger.Info("Removing stale container", slog.String("host", docker.HostName(host.SSH)), slog.String("container", name))

		if err := host.Remove(ctx, name); err != nil {
			return err
		}
	}

	return nil
}

// plan returns the services of b and whether each host needs its setup. It refuses a running service of
// another specification and a free service whose port is in use.
func plan(ctx context.Context, hosts []*docker.Host, b Backend, facts []docker.Facts) ([]Service, []bool, error) {
	factsBySSH := map[string]docker.Facts{}
	for i, host := range hosts {
		factsBySSH[host.SSH] = facts[i]
	}

	services, err := b.Services(factsBySSH)
	if err != nil {
		return nil, nil, err
	}

	prepare := make([]bool, len(hosts))

	if err := parallel(ctx, len(hosts), func(ctx context.Context, i int) error {
		var err error

		prepare[i], err = check(ctx, hosts[i], services, facts[i])

		return err
	}); err != nil {
		return nil, nil, err
	}

	return services, prepare, nil
}

// check is true when the host has a service to create and runs no worker.
func check(ctx context.Context, host *docker.Host, services []Service, facts docker.Facts) (bool, error) {
	absent, keptWorker := false, false

	for i := range services {
		service := &services[i]
		if service.Host != host.SSH {
			continue
		}

		state, err := host.State(ctx, &service.Container)
		switch {
		case err != nil:
			return false, err
		case state == docker.Changed:
			return false, specChanged(fmt.Errorf("%s on %s: %w", service.Container.Name, docker.HostName(host.SSH), docker.ErrSpecChanged))
		case state == docker.Kept:
			keptWorker = keptWorker || i > 0 // services[0] is the coordinator

			continue
		}

		absent = true

		for _, port := range service.Ports {
			if facts.Listening[port] {
				return false, fmt.Errorf("port %d on %s is in use, %s needs it, stop the process that listens on it", port, docker.HostName(host.SSH), service.Label)
			}
		}
	}

	return absent && !keptWorker, nil
}

func (e *Engine) prepare(ctx context.Context, hosts []*docker.Host, prepare []bool, b Backend, out *docker.Output) error {
	return parallel(ctx, len(hosts), func(ctx context.Context, i int) error {
		logger := e.logger.With(slog.String("host", docker.HostName(hosts[i].SSH)))
		if !prepare[i] {
			logger.Info("Setup skipped, the host runs a worker or has nothing to create")

			return nil
		}

		return b.Prepare(ctx, logger, hosts[i], out)
	})
}

// startServices starts the coordinator before the workers.
func (e *Engine) startServices(ctx context.Context, bySSH map[string]*docker.Host, services []Service) error {
	if _, err := e.start(ctx, bySSH[services[0].Host], &services[0]); err != nil {
		return err
	}

	workers := services[1:]

	return parallel(ctx, len(workers), func(ctx context.Context, i int) error {
		_, err := e.start(ctx, bySSH[workers[i].Host], &workers[i])

		return err
	})
}

// start ensures the container of service and waits until it is ready. The bool is true once the create
// succeeds, also when a later step fails.
func (e *Engine) start(ctx context.Context, host *docker.Host, service *Service) (bool, error) {
	logger := e.logger.With(
		slog.String("host", docker.HostName(host.SSH)),
		slog.String("service", service.Label),
		slog.String("container", service.Container.Name),
	)

	created, err := host.Ensure(ctx, service.Container)
	if errors.Is(err, docker.ErrSpecChanged) {
		return false, specChanged(err)
	}

	if err != nil {
		return created, err
	}

	if created {
		logger.Info("Container started")
	} else {
		logger.Info("Container already running")
	}

	if err := host.Wait(ctx, service.Container.Name, service.Ready, service.Timeout); err != nil {
		return created, err
	}

	logger.Info("Service ready")

	return created, nil
}

// startSidecars starts each sidecar. A sidecar that fails costs only its metrics, so the error is a warning.
func (e *Engine) startSidecars(ctx context.Context, bySSH map[string]*docker.Host, sidecars []Service) {
	if err := joined(len(sidecars), func(i int) error {
		return e.startSidecar(ctx, bySSH[sidecars[i].Host], &sidecars[i])
	}); err != nil {
		e.logger.Warn("Telemetry unavailable", slog.Any("error", err))
	}
}

func specChanged(err error) error {
	return fmt.Errorf("%w, run provoor down first to apply the change", err)
}

func rollback(ctx context.Context, hosts []*docker.Host) error {
	if err := joined(len(hosts), func(i int) error { return hosts[i].Rollback(ctx) }); err != nil {
		return fmt.Errorf("rolling back the cluster, run provoor down with the same configuration to remove the rest: %w", err)
	}

	return nil
}

// Down removes each container of the cluster of b, also the leftovers of a command that crashed. With
// volumes, it also removes the cache volumes. One unreachable host does not stop the others.
func (e *Engine) Down(ctx context.Context, b Backend, volumes bool) error {
	role := docker.Role(b.Base().Zkvm)

	ssh := destinations(b)
	if err := joined(len(ssh), func(i int) error { return e.down(ctx, ssh[i], role, volumes) }); err != nil {
		return err
	}

	var names []string
	for _, deployed := range b.Containers() {
		if !slices.Contains(names, deployed.Name) {
			names = append(names, deployed.Name)
		}
	}

	e.logger.Info("Logs remain in the journal of each host",
		slog.String("command", "journalctl CONTAINER_NAME="+strings.Join(names, " or CONTAINER_NAME=")),
	)

	return nil
}

// Volumes lists the cache volumes that Down with volumes removes, by the SSH destination of each host.
func (e *Engine) Volumes(ctx context.Context, b Backend) (map[string][]string, error) {
	role := docker.Role(b.Base().Zkvm)
	volumes := map[string][]string{}

	for _, ssh := range destinations(b) {
		host, err := e.dial(ctx, ssh)
		if err != nil {
			return nil, err
		}

		volumes[ssh], err = host.Volumes(ctx, role)
		_ = host.Close()

		if err != nil {
			return nil, err
		}
	}

	return volumes, nil
}

func (e *Engine) down(ctx context.Context, ssh string, role docker.Role, volumes bool) error {
	host, err := e.dial(ctx, ssh)
	if err != nil {
		return err
	}
	defer func() { _ = host.Close() }()

	node := docker.HostName(ssh)
	logger := e.logger.With(slog.String("host", node))

	var errs []error

	containers, err := host.Containers(ctx, "", true)
	errs = append(errs, err)
	shared := slices.ContainsFunc(containers, func(summary container.Summary) bool {
		return docker.OtherCluster(role, summary.Labels, strings.TrimPrefix(summary.Names[0], "/"))
	})
	containers = slices.DeleteFunc(containers, func(summary container.Summary) bool {
		return !docker.Owns(role, summary.Labels, strings.TrimPrefix(summary.Names[0], "/")) || shared && strings.HasPrefix(summary.Names[0], "/provoor-")
	})

	if shared {
		logger.Info("Sidecars kept, another cluster runs on this host")
	}
	// Workers go before their coordinator, and the sidecars go last so the metrics cover the teardown.
	slices.SortStableFunc(containers, func(a, b container.Summary) int { return removalRank(a.Names[0]) - removalRank(b.Names[0]) })

	for i := range containers {
		name := strings.TrimPrefix(containers[i].Names[0], "/")
		if err := host.Remove(ctx, name); err != nil {
			errs = append(errs, err)

			continue
		}

		logger.Info("Container removed", slog.String("container", name))
	}

	if volumes {
		names, err := host.Volumes(ctx, role)

		errs = append(errs, err)
		for _, name := range names {
			if err := host.RemoveVolume(ctx, name); err != nil {
				errs = append(errs, err)

				continue
			}

			logger.Info("Volume removed", slog.String("volume", name))
		}
	}

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("down on %s: %w", node, err)
	}

	return nil
}

func removalRank(name string) int {
	switch {
	case strings.HasPrefix(name, "/provoor-"):
		return 2
	case strings.HasSuffix(name, "-coordinator"):
		return 1
	}

	return 0
}

func destinations(b Backend) []string {
	all := b.Base().Hosts()
	for _, sidecar := range b.Base().Telemetry.Sidecars {
		all = append(all, sidecar.SSH)
	}

	var distinct []string
	for _, ssh := range all {
		if !slices.Contains(distinct, ssh) {
			distinct = append(distinct, ssh)
		}
	}

	return distinct
}

// withSidecars returns the containers of b, then the sidecars.
func withSidecars(b Backend, sidecars []Service) []Deployed {
	deployed := b.Containers()
	for i := range sidecars {
		deployed = append(deployed, Deployed{Host: sidecars[i].Host, Name: sidecars[i].Container.Name, Label: sidecars[i].Label})
	}

	return deployed
}

func byDestination(hosts []*docker.Host) map[string]*docker.Host {
	bySSH := make(map[string]*docker.Host, len(hosts))
	for _, host := range hosts {
		bySSH[host.SSH] = host
	}

	return bySSH
}

func closeAll(hosts []*docker.Host) {
	for _, host := range hosts {
		if host != nil {
			_ = host.Close()
		}
	}
}

// RunJob runs a setup job on host and relays its output to out, each line prefixed with label.
func RunJob(ctx context.Context, host *docker.Host, job *docker.Container, label string, out *docker.Output) error {
	writer := out.Prefixed(label)
	defer writer.Flush()

	return host.Run(ctx, job, writer)
}

// parallel runs f for each index and cancels the others on the first error.
func parallel(ctx context.Context, n int, f func(ctx context.Context, i int) error) error {
	g, ctx := errgroup.WithContext(ctx)
	for i := range n {
		g.Go(func() error { return f(ctx, i) })
	}

	return g.Wait()
}

// joined runs f for each index to its end and joins the errors.
func joined(n int, f func(i int) error) error {
	errs := make([]error, n)

	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()

			errs[i] = f(i)
		}()
	}

	wg.Wait()

	return errors.Join(errs...)
}

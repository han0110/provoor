// Package deploy holds the shared cluster configuration, the engine of up, down, ps, and logs,
// and the sidecars.
package deploy

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/api/types/container"
	"golang.org/x/sync/errgroup"

	"github.com/han0110/provoor/internal/docker"
)

type Service struct {
	Host      string // SSH destination
	Label     string // name in the progress lines
	Container docker.Container
	Ports     []int // host ports that must be free before a create
	Ready     docker.Probe
	Timeout   time.Duration
}

// Label is the name in the progress lines and the dump files.
type Deployed struct{ Host, Name, Label string }

type Backend interface {
	Base() *Config
	Containers() []Deployed // the coordinator, then the workers, from the configuration alone
	// Resolve runs before Up dials a host, so a bad input fails before any change.
	Resolve(ctx context.Context) error
	Prepare(ctx context.Context, host *docker.Host, out *Output) error
	Services(facts map[string]docker.Facts) (coordinator Service, workers []Service, err error)
}

type Engine struct {
	Dial func(ctx context.Context, ssh string) (*docker.Host, error)
}

// A failed Up removes the containers that it created and keeps the volumes as a cache.
func (e Engine) Up(ctx context.Context, b Backend, w io.Writer) (err error) {
	out := NewOutput(w)
	cfg := b.Base()
	role := docker.Role(cfg.Zkvm)
	if err := b.Resolve(ctx); err != nil {
		return err
	}
	hosts, err := e.connect(ctx, destinations(b))
	if err != nil {
		return err
	}
	defer closeAll(hosts)
	defer func() {
		if err != nil {
			err = errors.Join(err, joined(len(hosts), func(i int) error { return hosts[i].Rollback(ctx) }))
		}
	}()

	sidecars := sidecarServices(cfg.Telemetry)
	names := map[string][]string{}
	for _, deployed := range b.Containers() {
		names[deployed.Host] = append(names[deployed.Host], deployed.Name)
	}
	for _, sidecar := range sidecars {
		names[sidecar.Host] = append(names[sidecar.Host], sidecar.Container.Name)
	}
	ref := cfg.ImageRef()
	stale := make([][]string, len(hosts))
	if err := parallel(ctx, len(hosts), func(ctx context.Context, i int) (err error) {
		out.Printf("[%s] pulling %s", docker.HostName(hosts[i].SSH), ref)
		if err := hosts[i].Pull(ctx, ref); err != nil {
			return err
		}
		stale[i], err = hosts[i].Check(ctx, role, names[hosts[i].SSH])
		return err
	}); err != nil {
		return err
	}
	// OpenVM runs its keygen on each host of the cluster, ZisK its setup on the worker hosts.
	gpuHosts := cfg.Hosts()[1:]
	if cfg.Zkvm == "openvm" {
		gpuHosts = cfg.Hosts()
	}
	facts := make([]docker.Facts, len(hosts))
	if err := parallel(ctx, len(hosts), func(ctx context.Context, i int) (err error) {
		// Without its stale container, a port in the facts belongs to a foreign process,
		// and the GPUs are free for the setup.
		for _, name := range stale[i] {
			if err := hosts[i].Remove(ctx, name); err != nil {
				return err
			}
		}
		facts[i], err = hosts[i].Facts(ctx, ref, slices.Contains(gpuHosts, hosts[i].SSH))
		return err
	}); err != nil {
		return err
	}

	bySSH := map[string]*docker.Host{}
	factsBySSH := map[string]docker.Facts{}
	for i, host := range hosts {
		bySSH[host.SSH], factsBySSH[host.SSH] = host, facts[i]
	}
	coordinator, workers, err := b.Services(factsBySSH)
	if err != nil {
		return err
	}
	services := append([]Service{coordinator}, workers...)
	prepare := make([]bool, len(hosts))
	if err := parallel(ctx, len(hosts), func(ctx context.Context, i int) (err error) {
		prepare[i], err = check(ctx, hosts[i], services, facts[i])
		return err
	}); err != nil {
		return err
	}

	if err := parallel(ctx, len(hosts), func(ctx context.Context, i int) error {
		if !prepare[i] {
			out.Printf("[%s] setup skipped, the host runs a worker or has nothing to create", docker.HostName(hosts[i].SSH))
			return nil
		}
		return b.Prepare(ctx, hosts[i], out)
	}); err != nil {
		return err
	}

	if _, err := start(ctx, bySSH[coordinator.Host], coordinator, out); err != nil {
		return err
	}
	if err := parallel(ctx, len(workers), func(ctx context.Context, i int) error {
		_, err := start(ctx, bySSH[workers[i].Host], workers[i], out)
		return err
	}); err != nil {
		return err
	}

	if err := joined(len(sidecars), func(i int) error {
		return startSidecar(ctx, bySSH[sidecars[i].Host], sidecars[i], out)
	}); err != nil {
		out.Printf("telemetry unavailable: %v", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	out.Printf("cluster ready, coordinator on %s, %d workers", docker.HostName(coordinator.Host), len(workers))
	return nil
}

// One unreachable host does not stop the others.
func (e Engine) Down(ctx context.Context, b Backend, volumes bool, w io.Writer) error {
	out := NewOutput(w)
	role := docker.Role(b.Base().Zkvm)
	ssh := destinations(b)
	if err := joined(len(ssh), func(i int) error { return e.down(ctx, ssh[i], role, volumes, out) }); err != nil {
		return err
	}
	var names []string
	for _, deployed := range b.Containers() {
		if !slices.Contains(names, deployed.Name) {
			names = append(names, deployed.Name)
		}
	}
	out.Printf("logs remain available via journalctl CONTAINER_NAME=%s on each host", strings.Join(names, " or CONTAINER_NAME="))
	return nil
}

func (e Engine) down(ctx context.Context, ssh string, role docker.Role, volumes bool, out *Output) error {
	host, err := e.Dial(ctx, ssh)
	if err != nil {
		return err
	}
	defer func() { _ = host.Close() }()
	node := docker.HostName(ssh)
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
		out.Printf("[%s] sidecars kept, another cluster runs on this host", node)
	}
	// Workers go before their coordinator, and the sidecars go last so the metrics cover the teardown.
	slices.SortStableFunc(containers, func(a, b container.Summary) int { return removalRank(a) - removalRank(b) })
	for _, summary := range containers {
		name := strings.TrimPrefix(summary.Names[0], "/")
		if err := host.Remove(ctx, name); err != nil {
			errs = append(errs, err)
			continue
		}
		out.Printf("[%s] %s stopped and removed", node, name)
	}
	if volumes {
		names, err := host.Volumes(ctx, role)
		errs = append(errs, err)
		for _, name := range names {
			if err := host.RemoveVolume(ctx, name); err != nil {
				errs = append(errs, err)
				continue
			}
			out.Printf("[%s] volume %s removed", node, name)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("down on %s: %w", node, err)
	}
	return nil
}

func removalRank(summary container.Summary) int {
	switch name := summary.Names[0]; {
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

func (e Engine) connect(ctx context.Context, destinations []string) ([]*docker.Host, error) {
	hosts := make([]*docker.Host, len(destinations))
	ids := make([]string, len(destinations))
	err := parallel(ctx, len(destinations), func(ctx context.Context, i int) (err error) {
		if hosts[i], err = e.Dial(ctx, destinations[i]); err != nil {
			return err
		}
		if ids[i], err = hosts[i].DaemonID(ctx); err != nil {
			return fmt.Errorf("reading the docker info of %s: %w", docker.HostName(destinations[i]), err)
		}
		return nil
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

func closeAll(hosts []*docker.Host) {
	for _, host := range hosts {
		if host != nil {
			_ = host.Close()
		}
	}
}

// prepare is true when the host has a service to create and runs no worker.
func check(ctx context.Context, host *docker.Host, services []Service, facts docker.Facts) (prepare bool, err error) {
	absent, keptWorker := false, false
	for i, service := range services {
		if service.Host != host.SSH {
			continue
		}
		state, err := host.State(ctx, service.Container)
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

func specChanged(err error) error {
	return fmt.Errorf("%w, run provoor down first to apply the change", err)
}

func start(ctx context.Context, host *docker.Host, service Service, out *Output) (created bool, err error) {
	created, err = host.Ensure(ctx, service.Container)
	if errors.Is(err, docker.ErrSpecChanged) {
		return false, specChanged(err)
	}
	if err != nil {
		return created, err
	}
	if created {
		out.Printf("[%s] starting %s", service.Label, service.Container.Name)
	} else {
		out.Printf("[%s] %s already running", service.Label, service.Container.Name)
	}
	if err := host.Wait(ctx, service.Container.Name, service.Ready, service.Timeout); err != nil {
		return created, err
	}
	out.Printf("[%s] ready", service.Label)
	return created, nil
}

func RunJob(ctx context.Context, host *docker.Host, job docker.Container, label string, out *Output) error {
	writer := out.Prefixed(label)
	defer writer.Flush()
	return host.Run(ctx, job, writer)
}

func parallel(ctx context.Context, n int, f func(ctx context.Context, i int) error) error {
	g, ctx := errgroup.WithContext(ctx)
	for i := range n {
		g.Go(func() error { return f(ctx, i) })
	}
	return g.Wait()
}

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

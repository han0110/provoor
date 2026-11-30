package deploy

import (
	"context"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/go-units"

	"github.com/han0110/provoor/pkg/docker"
)

const absentState = "absent"

type listed struct {
	host    *docker.Host
	name    string
	label   string
	summary container.Summary
}

// Ps prints a table of the containers of the cluster of b to w. A nil backend lists each labeled container
// of the local daemon.
func (e *Engine) Ps(ctx context.Context, b Backend, all bool, w io.Writer) error {
	hosts, entries, err := e.list(ctx, b, all)
	if err != nil {
		return err
	}

	closeAll(hosts)

	table := tabwriter.NewWriter(w, 10, 1, 3, ' ', 0)
	fmt.Fprintln(table, "NODE\tNAME\tIMAGE\tCOMMAND\tCREATED\tSTATUS\tPORTS")

	for i := range entries {
		entry := &entries[i]
		summary := &entry.summary

		command := []rune(summary.Command)
		if len(command) > 20 {
			command = append(command[:19], '\u2026')
		}

		fmt.Fprintf(table, "%s\t%s\t%s\t%q\t%s ago\t%s\t%s\n",
			docker.HostName(entry.host.SSH), entry.name, summary.Image, string(command),
			units.HumanDuration(time.Since(time.Unix(summary.Created, 0))), summary.Status, ports(summary.Ports))
	}

	return table.Flush()
}

// Logs copies the log of each container of the cluster of b to w, each line prefixed with the label of the
// container. With follow, it streams until the context ends.
func (e *Engine) Logs(ctx context.Context, b Backend, follow, timestamps bool, w io.Writer) error {
	// A stopped container still holds the log of its last run.
	hosts, entries, err := e.list(ctx, b, true)
	if err != nil {
		return err
	}
	defer closeAll(hosts)

	out := docker.NewOutput(w)

	err = parallel(ctx, len(entries), func(ctx context.Context, i int) error {
		writer := out.Prefixed(entries[i].label)
		defer writer.Flush()

		return entries[i].host.Logs(ctx, entries[i].name, container.LogsOptions{Follow: follow, Timestamps: timestamps}, writer)
	})
	if ctx.Err() != nil {
		return nil
	}

	return err
}

// DryRun prints to w a table of what Up would do on each host of b. It refuses what the checks of Up before
// the facts probe refuse. It makes only read-only daemon calls, so it skips the facts probe, which runs a
// container.
func (e *Engine) DryRun(ctx context.Context, b Backend, w io.Writer) error {
	if err := b.Resolve(ctx); err != nil {
		return err
	}

	hosts, err := e.connect(ctx, destinations(b))
	if err != nil {
		return err
	}
	defer closeAll(hosts)

	deployed := withSidecars(b, sidecarServices(b.Base().Telemetry, e.sidecarStable))
	rows := make([][]string, len(hosts))

	if err := parallel(ctx, len(hosts), func(ctx context.Context, i int) error {
		var err error

		rows[i], err = plannedRows(ctx, hosts[i], b.Base(), deployed, len(b.Containers()))

		return err
	}); err != nil {
		return err
	}

	table := tabwriter.NewWriter(w, 10, 1, 3, ' ', 0)
	fmt.Fprintln(table, "NODE\tKIND\tNAME\tSTATE\tACTION")

	for i, host := range hosts {
		for _, row := range rows[i] {
			fmt.Fprintf(table, "%s\t%s\n", docker.HostName(host.SSH), row)
		}
	}

	if err := table.Flush(); err != nil {
		return err
	}

	e.logger.Info("Dry run skipped the facts probe, so it did not check the GPUs, the CPU count, the free ports, or a changed specification of a running container")

	return nil
}

// plannedRows returns the rows of host in the order of Up. The first services of deployed are the coordinator
// and the workers, and the sidecars follow. The setup rule is the one of check.
func plannedRows(ctx context.Context, host *docker.Host, cfg *Config, deployed []Deployed, services int) ([]string, error) {
	role := docker.Role(cfg.Zkvm)

	var names, volumes []string

	for _, d := range deployed {
		if d.Host != host.SSH {
			continue
		}

		names = append(names, d.Name)
		for _, volume := range d.Volumes {
			if !slices.Contains(volumes, volume) {
				volumes = append(volumes, volume)
			}
		}
	}

	stale, err := host.Check(ctx, role, names)
	if err != nil {
		return nil, err
	}

	hasImage, err := host.HasImage(ctx, cfg.ImageRef())
	if err != nil {
		return nil, err
	}

	imageState := absentState
	if hasImage {
		imageState = "present"
	}

	rows := []string{"image\t" + cfg.ImageRef() + "\t" + imageState + "\tpull"}

	for _, volume := range volumes {
		var exists bool
		if exists, err = host.HasVolume(ctx, role, volume); err != nil {
			return nil, err
		}

		state, action := absentState, "create"
		if exists {
			state, action = "present", "keep"
		}

		rows = append(rows, "volume\t"+volume+"\t"+state+"\t"+action)
	}

	summaries, err := host.Containers(ctx, role, true)
	if err != nil {
		return nil, err
	}

	states := map[string]string{}
	for i := range summaries {
		states[strings.TrimPrefix(summaries[i].Names[0], "/")] = summaries[i].State
	}

	var containers []string

	toCreate, keptWorker := false, false

	for i, d := range deployed {
		if d.Host != host.SSH {
			continue
		}

		state, exists := states[d.Name]
		kept := exists && !slices.Contains(stale, d.Name)
		action := "replace"

		switch {
		case !exists:
			state, action = absentState, "create"
		case kept:
			action = "keep"
		}

		if i < services {
			toCreate = toCreate || !kept
			keptWorker = keptWorker || kept && i > 0 // deployed[0] is the coordinator
		}

		containers = append(containers, "container\t"+d.Name+"\t"+state+"\t"+action)
	}

	setup := "skip"
	if toCreate && !keptWorker {
		setup = "run"
	}

	rows = append(rows, "setup\t"+cfg.Zkvm+"\t-\t"+setup)

	return append(rows, containers...), nil
}

func (e *Engine) list(ctx context.Context, b Backend, all bool) ([]*docker.Host, []listed, error) {
	ssh, role := []string{""}, docker.Role("")

	var deployed []Deployed

	if b != nil {
		ssh, role = destinations(b), docker.Role(b.Base().Zkvm)
		deployed = withSidecars(b, sidecarServices(b.Base().Telemetry, e.sidecarStable))
	}

	hosts, err := e.connect(ctx, ssh)
	if err != nil {
		return nil, nil, err
	}

	var entries []listed

	for _, host := range hosts {
		summaries, err := host.Containers(ctx, role, all)
		if err != nil {
			closeAll(hosts)

			return nil, nil, err
		}

		for j := range summaries {
			name := strings.TrimPrefix(summaries[j].Names[0], "/")
			label := name

			if b != nil {
				i := slices.IndexFunc(deployed, func(d Deployed) bool { return d.Host == host.SSH && d.Name == name })
				if i < 0 {
					continue
				}

				label = deployed[i].Label
			}

			entries = append(entries, listed{host: host, name: name, label: label, summary: summaries[j]})
		}
	}

	return hosts, entries, nil
}

func ports(list []container.Port) string {
	rendered := make([]string, len(list))
	for i, port := range list {
		rendered[i] = fmt.Sprintf("%d/%s", port.PrivatePort, port.Type)
		if port.IP != "" {
			rendered[i] = net.JoinHostPort(port.IP, strconv.Itoa(int(port.PublicPort))) + "->" + rendered[i]
		}
	}

	return strings.Join(rendered, ", ")
}

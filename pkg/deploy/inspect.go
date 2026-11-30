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

func (e *Engine) list(ctx context.Context, b Backend, all bool) ([]*docker.Host, []listed, error) {
	ssh, role := []string{""}, docker.Role("")

	var deployed []Deployed

	if b != nil {
		ssh, role = destinations(b), docker.Role(b.Base().Zkvm)

		deployed = b.Containers()

		sidecars := sidecarServices(b.Base().Telemetry, e.sidecarStable)
		for i := range sidecars {
			deployed = append(deployed, Deployed{Host: sidecars[i].Host, Name: sidecars[i].Container.Name, Label: sidecars[i].Label})
		}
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

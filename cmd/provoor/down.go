package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
)

// newDownCmd asks the question of --volumes only when terminal reports the command input as a terminal.
func newDownCmd(engine *deploy.Engine, terminal func(io.Reader) bool) *cobra.Command {
	var volumes, force bool

	cmd := clusterCommand("down", "Stops and removes the proving cluster containers", false,
		func(cmd *cobra.Command, b deploy.Backend) error {
			if volumes && !force {
				if err := confirmVolumes(cmd, engine, b, terminal); err != nil {
					return err
				}
			}

			return engine.Down(cmd.Context(), b, volumes)
		})
	cmd.Flags().BoolVar(&volumes, "volumes", false, "remove the cache volumes too")
	cmd.Flags().BoolVarP(&force, "force", "f", false, "skip confirmation prompt")

	return cmd
}

// confirmVolumes lists the cache volumes of each host on stderr and asks before down removes them,
// since a proving key takes minutes to build again.
func confirmVolumes(cmd *cobra.Command, engine *deploy.Engine, b deploy.Backend, terminal func(io.Reader) bool) error {
	if !terminal(cmd.InOrStdin()) {
		return errors.New("down --volumes asks before it removes the cache volumes, but stdin is not a terminal, pass --force to remove them without the question")
	}

	volumes, err := engine.Volumes(cmd.Context(), b)
	if err != nil {
		return err
	}

	var lines []string

	for _, ssh := range slices.Sorted(maps.Keys(volumes)) {
		for _, name := range volumes[ssh] {
			lines = append(lines, fmt.Sprintf("  - %s on %s\n", name, docker.HostName(ssh)))
		}
	}

	stderr := cmd.ErrOrStderr()
	fmt.Fprintf(stderr, "Volumes to remove (%d):\n%s", len(lines), strings.Join(lines, ""))
	fmt.Fprint(stderr, "Remove the containers and these volumes? [y/N] ")

	// A read error or the end of the input leaves no yes.
	answer, _ := bufio.NewReader(cmd.InOrStdin()).ReadString('\n')
	if answer = strings.ToLower(strings.TrimSpace(answer)); answer != "y" && answer != "yes" {
		return errors.New("down cancelled, nothing was removed")
	}

	return nil
}

func isTerminal(r io.Reader) bool {
	file, ok := r.(*os.File)
	if !ok {
		return false
	}

	info, err := file.Stat()

	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

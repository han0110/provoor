package main

import (
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
)

func newUpCmd(logger *slog.Logger) *cobra.Command {
	var dryRun bool

	engine := deploy.NewEngine(logger, docker.Dial)
	cmd := clusterCommand("up", "Deploys the proving cluster and blocks until it is ready", false,
		func(cmd *cobra.Command, b deploy.Backend) error {
			if dryRun {
				return engine.DryRun(cmd.Context(), b, cmd.OutOrStdout())
			}

			return engine.Up(cmd.Context(), b, cmd.OutOrStdout())
		})
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print what up would do on each host and change nothing")

	return cmd
}

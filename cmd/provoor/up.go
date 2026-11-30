package main

import (
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
)

func newUpCmd(logger *slog.Logger) *cobra.Command {
	engine := deploy.NewEngine(logger, docker.Dial)

	return clusterCommand("up", "Deploys the proving cluster and blocks until it is ready", false,
		func(cmd *cobra.Command, b deploy.Backend) error {
			return engine.Up(cmd.Context(), b, cmd.OutOrStdout())
		})
}

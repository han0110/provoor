package main

import (
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
)

func newDownCmd(logger *slog.Logger) *cobra.Command {
	var volumes bool

	engine := deploy.NewEngine(logger, docker.Dial)
	cmd := clusterCommand("down", "Stops and removes the proving cluster containers", false,
		func(cmd *cobra.Command, b deploy.Backend) error { return engine.Down(cmd.Context(), b, volumes) })
	cmd.Flags().BoolVar(&volumes, "volumes", false, "remove the cache volumes too")

	return cmd
}

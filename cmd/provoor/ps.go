package main

import (
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
)

func newPsCmd(logger *slog.Logger) *cobra.Command {
	var all bool

	engine := deploy.NewEngine(logger, docker.Dial)
	cmd := clusterCommand("ps", "Lists the containers provoor deployed", true,
		func(cmd *cobra.Command, b deploy.Backend) error {
			return engine.Ps(cmd.Context(), b, all, cmd.OutOrStdout())
		})
	cmd.Flags().BoolVarP(&all, "all", "a", false, "list the stopped containers too")

	return cmd
}

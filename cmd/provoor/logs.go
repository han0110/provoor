package main

import (
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
)

func newLogsCmd(logger *slog.Logger) *cobra.Command {
	var (
		follow     bool
		timestamps bool
	)

	engine := deploy.NewEngine(logger, docker.Dial)
	cmd := clusterCommand("logs", "Prints the logs of the deployed cluster containers", true,
		func(cmd *cobra.Command, b deploy.Backend) error {
			return engine.Logs(cmd.Context(), b, follow, timestamps, cmd.OutOrStdout())
		})
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "keep streaming until interrupted")
	cmd.Flags().BoolVarP(&timestamps, "timestamps", "t", false, "print the timestamp of every line")
	cmd.AddCommand(newLogsDumpCmd(engine))

	return cmd
}

func newLogsDumpCmd(engine *deploy.Engine) *cobra.Command {
	var (
		runDir string
		sudo   bool
	)

	cmd := clusterCommand("dump", "Writes the journal of the coordinator and every worker for a run's time window into the run directory", false,
		func(cmd *cobra.Command, b deploy.Backend) error {
			return engine.Dump(cmd.Context(), b, runDir, sudo, cmd.OutOrStdout())
		})
	cmd.Flags().StringVar(&runDir, "run", "", "benchmark run directory, which names the time window")
	cmd.Flags().BoolVar(&sudo, "sudo", false, "run journalctl under sudo -n on the remote hosts")
	_ = cmd.MarkFlagRequired("run")

	return cmd
}

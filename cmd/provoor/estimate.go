package main

import (
	"log/slog"
	"runtime"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/estimate"
)

func newEstimateCmd(logger *slog.Logger, kind estimate.Kind, short, linkShort, concurrencyUsage string) *cobra.Command {
	var (
		ereTag      string
		elfSource   string
		concurrency int
	)

	runner := estimate.NewRunner(logger, kind, docker.Dial)
	cmd := &cobra.Command{
		Use:   kind.Name + " <run-dir | benchmarkoor-config>",
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runEstimate(cmd, runner, args[0], ereTag, elfSource, concurrency)
		},
	}
	cmd.Flags().StringVar(&ereTag, "ere-tag", "", "ere-server image tag, by default the one the zkvm labels map to")
	cmd.Flags().StringVar(&elfSource, "elf", "", "guest ELF source of a run directory, a local path or an http(s) URL")
	cmd.Flags().IntVarP(&concurrency, "concurrency", "c", min(16, runtime.NumCPU()), concurrencyUsage)
	cmd.AddCommand(&cobra.Command{
		Use:   "link <run-dir> <" + kind.Name + "-dir>",
		Short: linkShort,
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runner.Link(cmd.Context(), args[0], args[1])
		},
	}, &cobra.Command{
		Use:   "status <run-dir>",
		Short: "Prints as JSON whether the zkvm labels of a run map to an image, and its test, failure, pending, and missing test file counts of the " + kind.Name,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runner.Status(args[0], cmd.OutOrStdout())
		},
	})

	return cmd
}

// runEstimate writes the result ids and the relayed ere-server log to stdout, and its progress to the logger.
func runEstimate(cmd *cobra.Command, runner *estimate.Runner, target, ereTag, elfSource string, concurrency int) error {
	return runner.Run(cmd.Context(), target, ereTag, elfSource, concurrency, cmd.OutOrStdout())
}

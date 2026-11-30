package main

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/estimate"
	"github.com/han0110/provoor/pkg/openvm"
	"github.com/han0110/provoor/pkg/prove"
	"github.com/han0110/provoor/pkg/zisk"
)

func newRoot(logger *slog.Logger) *cobra.Command {
	root := &cobra.Command{
		Use:          "provoor",
		Short:        "Deploys zkVM proving clusters and forwards benchmark requests to them",
		Version:      version,
		SilenceUsage: true,
	}

	root.AddCommand(
		newUpCmd(logger),
		newDownCmd(deploy.NewEngine(logger, docker.Dial), isTerminal),
		newPsCmd(logger),
		newLogsCmd(logger),
		newServeCmd(),
		newEstimateCmd(logger, estimate.Estimate, "Estimates the proving cost of every test of a benchmark run or of a benchmarkoor configuration",
			"Renames an estimate to the id of a run with the same suite and guest ELF, so the UI links them",
			"concurrent estimations"),
		newEstimateCmd(logger, estimate.Profile, "Profiles the proving cost per guest call stack of every test of a benchmark run or of a benchmarkoor configuration",
			"Renames a profile and its estimate to the id of a run with the same suite and guest ELF, so the UI links them",
			"concurrent profiled tests"),
	)

	return root
}

// clusterCommand builds a command that takes --config and runs on its backend. A localDefault command
// without --config runs on the local daemon with a nil backend.
func clusterCommand(use, short string, localDefault bool, run func(cmd *cobra.Command, b deploy.Backend) error) *cobra.Command {
	var configPath string

	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if localDefault && configPath == "" {
				return run(cmd, nil)
			}

			b, err := loadBackend(configPath)
			if err != nil {
				return err
			}

			return run(cmd, b)
		},
	}

	usage := "cluster configuration file"
	if localDefault {
		usage += ", by default the local daemon"
	}

	cmd.Flags().StringVar(&configPath, "config", "", usage)

	if !localDefault {
		_ = cmd.MarkFlagRequired("config")
	}

	return cmd
}

type zkvmFuncs struct {
	load func(path string) (deploy.Backend, error)
	dial func(ctx context.Context, logger *slog.Logger, endpoint string, elf, verifyingKey []byte) (*prove.Prover, error)
}

func lookupZkvm(name string) (zkvmFuncs, error) {
	switch name {
	case "zisk":
		return zkvmFuncs{func(path string) (deploy.Backend, error) { return zisk.Load(path) }, zisk.Dial}, nil
	case "openvm":
		return zkvmFuncs{func(path string) (deploy.Backend, error) { return openvm.Load(path) }, openvm.Dial}, nil
	}

	return zkvmFuncs{}, fmt.Errorf("zkvm %q is not supported, use zisk or openvm", name)
}

func loadBackend(path string) (deploy.Backend, error) {
	name, err := deploy.Zkvm(path)
	if err != nil {
		return nil, err
	}

	funcs, err := lookupZkvm(name)
	if err != nil {
		return nil, err
	}

	return funcs.load(path)
}

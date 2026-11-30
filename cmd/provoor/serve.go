package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/pkg/deploy"
	"github.com/han0110/provoor/pkg/prove"
	"github.com/han0110/provoor/pkg/serve"
)

// The server stop includes the cancel of the job in flight. It must end before benchmarkoor removes the
// container, 30 s after SIGTERM.
const shutdownTimeout = 20 * time.Second

type serveFlags struct {
	zkvm                string
	statelessValidator  string
	elfSource           string
	verifyingKeySource  string
	coordinatorEndpoint string
	config              serve.Config
}

func newServeCmd() *cobra.Command {
	var flags serveFlags

	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Forwards benchmark requests to the proving cluster over JSON-RPC",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServe(cmd.Context(), cmd.OutOrStdout(), &flags)
		},
	}
	cmd.Flags().StringVar(&flags.zkvm, "zkvm", "", "proving backend, zisk or openvm")
	cmd.Flags().StringVar(&flags.statelessValidator, "stateless-validator", "", "stateless validator name, for example ethrex")
	cmd.Flags().StringVar(&flags.elfSource, "elf", "", "guest ELF source, a local path or an http(s) URL")
	cmd.Flags().StringVar(&flags.verifyingKeySource, "vk", "", "guest verifying key source, a local path or an http(s) URL")
	cmd.Flags().StringVar(&flags.coordinatorEndpoint, "coordinator-endpoint", "", "coordinator API endpoint, for example http://10.0.0.1:7000")
	cmd.Flags().StringVar(&flags.config.Listen, "listen", ":8551", "listen address")
	cmd.Flags().DurationVar(&flags.config.Budget, "timeout", prove.DefaultBudget, "per-proof timeout")
	cmd.Flags().StringVar(&flags.config.OnClusterError, "on-cluster-error", serve.OnClusterErrorFailTest, "fail-test answers an error and continues, fail-run exits")

	for _, flag := range []string{"zkvm", "stateless-validator", "elf", "vk", "coordinator-endpoint"} {
		_ = cmd.MarkFlagRequired(flag)
	}

	return cmd
}

// runServe dials the cluster and serves until the signal context ends or the server fails.
func runServe(ctx context.Context, stdout io.Writer, flags *serveFlags) error {
	// The text lines and the block lines of serve share stdout, see serve.Output.
	output := serve.NewOutput(stdout)
	logger := slog.New(slog.NewTextHandler(output, nil))

	config := flags.config
	config.ClientVersion = deploy.GuestELFName(flags.elfSource)
	// A timeout of zero or less selects the default.
	if config.Budget <= 0 {
		config.Budget = prove.DefaultBudget
	}

	if err := config.Validate(); err != nil {
		return err
	}

	funcs, err := lookupZkvm(flags.zkvm)
	if err != nil {
		return err
	}

	elf, verifyingKey, err := deploy.ResolveGuest(ctx, deploy.Guest{ELF: flags.elfSource, VK: flags.verifyingKeySource})
	if err != nil {
		return err
	}

	prover, err := funcs.dial(ctx, logger, flags.coordinatorEndpoint, elf, verifyingKey)
	if err != nil {
		return err
	}

	defer func() { _ = prover.Close() }()

	logger.Info("stateless validator provisioned", slog.String("stateless_validator", flags.statelessValidator))

	server := serve.NewServer(logger, prover, config, output)
	if err := server.Start(ctx); err != nil {
		return err
	}

	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-server.Failed():
	}

	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()

	stopErr := server.Stop(stopCtx)

	// A failure that lands together with the signal still ends the run with its error.
	if serveErr == nil {
		select {
		case serveErr = <-server.Failed():
		default:
		}
	}

	return errors.Join(serveErr, stopErr)
}

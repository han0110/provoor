// Command provoor deploys zkVM proving clusters and forwards benchmark requests to them.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/han0110/provoor/internal/deploy"
	"github.com/han0110/provoor/internal/docker"
	"github.com/han0110/provoor/internal/estimate"
	"github.com/han0110/provoor/internal/openvm"
	"github.com/han0110/provoor/internal/prove"
	"github.com/han0110/provoor/internal/serve"
	"github.com/han0110/provoor/internal/zisk"
)

// version is set at build time with -ldflags "-X main.version=<tag>".
var version = "dev"

func newRoot() *cobra.Command {
	root := &cobra.Command{
		Use:          "provoor",
		Short:        "Deploys zkVM proving clusters and forwards benchmark requests to them",
		Version:      version,
		SilenceUsage: true,
	}
	var volumes bool
	down := clusterCommand("down", "Stops and removes the proving cluster containers", false,
		func(ctx context.Context, b deploy.Backend, w io.Writer) error { return engine.Down(ctx, b, volumes, w) })
	down.Flags().BoolVar(&volumes, "volumes", false, "remove the cache volumes too")
	root.AddCommand(
		clusterCommand("up", "Deploys the proving cluster and blocks until it is ready", false, engine.Up),
		down,
		psCommand(),
		logsCommand(),
		serveCommand(),
		estimateCommand(estimate.Estimate, "Estimates the proving cost of every test of a benchmark run or of a benchmarkoor configuration",
			"Renames an estimate to the id of a run with the same suite and guest ELF, so the UI links them",
			"concurrent estimations"),
		estimateCommand(estimate.Profile, "Profiles the proving cost per guest call stack of every test of a benchmark run or of a benchmarkoor configuration",
			"Renames a profile and its estimate to the id of a run with the same suite and guest ELF, so the UI links them",
			"concurrent profiled tests"),
	)
	return root
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// A second signal kills a cleanup that hangs.
	go func() {
		<-ctx.Done()
		stop()
	}()

	if err := newRoot().ExecuteContext(ctx); err != nil {
		os.Exit(1)
	}
}

var engine = deploy.Engine{Dial: docker.Dial}

// A localDefault command without --config runs on the local daemon with a nil backend.
func clusterCommand(use, short string, localDefault bool, run func(context.Context, deploy.Backend, io.Writer) error) *cobra.Command {
	var configPath string
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if localDefault && configPath == "" {
				return run(cmd.Context(), nil, cmd.OutOrStdout())
			}
			b, err := loadBackend(configPath)
			if err != nil {
				return err
			}
			return run(cmd.Context(), b, cmd.OutOrStdout())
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
	dial func(ctx context.Context, endpoint string, elf, verifyingKey []byte) (*prove.Prover, error)
}

var zkvms = map[string]zkvmFuncs{
	"zisk":   {func(path string) (deploy.Backend, error) { return zisk.Load(path) }, zisk.Dial},
	"openvm": {func(path string) (deploy.Backend, error) { return openvm.Load(path) }, openvm.Dial},
}

func lookupZkvm(name string) (zkvmFuncs, error) {
	funcs, ok := zkvms[name]
	if !ok {
		return zkvmFuncs{}, fmt.Errorf("zkvm %q is not supported, only zisk and openvm", name)
	}
	return funcs, nil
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

func psCommand() *cobra.Command {
	var all bool
	cmd := clusterCommand("ps", "Lists the containers provoor deployed", true,
		func(ctx context.Context, b deploy.Backend, w io.Writer) error { return engine.Ps(ctx, b, all, w) })
	cmd.Flags().BoolVarP(&all, "all", "a", false, "list the stopped containers too")
	return cmd
}

func logsCommand() *cobra.Command {
	var (
		follow     bool
		timestamps bool
	)
	cmd := clusterCommand("logs", "Prints the logs of the deployed cluster containers", true,
		func(ctx context.Context, b deploy.Backend, w io.Writer) error {
			return engine.Logs(ctx, b, follow, timestamps, w)
		})
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "keep streaming until interrupted")
	cmd.Flags().BoolVarP(&timestamps, "timestamps", "t", false, "print the timestamp of every line")
	cmd.AddCommand(logsDumpCommand())
	return cmd
}

func logsDumpCommand() *cobra.Command {
	var (
		runDir string
		sudo   bool
	)
	cmd := clusterCommand("dump", "Writes the journal of the coordinator and every worker for a run's time window into the run directory", false,
		func(ctx context.Context, b deploy.Backend, w io.Writer) error {
			return deploy.Dump(ctx, b, runDir, sudo, w)
		})
	cmd.Flags().StringVar(&runDir, "run", "", "benchmark run directory, which names the time window")
	cmd.Flags().BoolVar(&sudo, "sudo", false, "run journalctl under sudo -n on the remote hosts")
	_ = cmd.MarkFlagRequired("run")
	return cmd
}

func serveCommand() *cobra.Command {
	var (
		zkvm                string
		statelessValidator  string
		elfSource           string
		verifyingKeySource  string
		coordinatorEndpoint string
		listen              string
		timeout             time.Duration
		onClusterError      string
	)
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Forwards benchmark requests to the proving cluster over JSON-RPC",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			funcs, err := lookupZkvm(zkvm)
			if err != nil {
				return err
			}
			if onClusterError != "fail-test" && onClusterError != "fail-run" {
				return fmt.Errorf("on-cluster-error %q is not fail-test or fail-run", onClusterError)
			}
			if timeout <= 0 {
				return fmt.Errorf("timeout %s is not positive, pass a duration such as %s", timeout, prove.DefaultBudget)
			}
			ctx, out := cmd.Context(), cmd.OutOrStdout()

			elf, verifyingKey, err := deploy.ResolveGuest(ctx, deploy.Guest{ELF: elfSource, VK: verifyingKeySource})
			if err != nil {
				return err
			}
			prover, err := funcs.dial(ctx, coordinatorEndpoint, elf, verifyingKey)
			if err != nil {
				return err
			}
			defer func() { _ = prover.Close() }()
			server := &serve.Server{
				Prover:        prover,
				ClientVersion: deploy.GuestELFName(elfSource),
				Budget:        timeout,
				FailRun:       onClusterError == "fail-run",
				Out:           out,
				Exit:          os.Exit,
			}
			prover.Logf = server.Logf
			server.Logf("stateless validator %s provisioned, %s", statelessValidator, prover.Cluster)
			return server.Run(ctx, listen)
		},
	}
	cmd.Flags().StringVar(&zkvm, "zkvm", "", "proving backend, zisk or openvm")
	cmd.Flags().StringVar(&statelessValidator, "stateless-validator", "", "stateless validator name, for example ethrex")
	cmd.Flags().StringVar(&elfSource, "elf", "", "guest ELF source, a local path or an http(s) URL")
	cmd.Flags().StringVar(&verifyingKeySource, "vk", "", "guest verifying key source, a local path or an http(s) URL")
	cmd.Flags().StringVar(&coordinatorEndpoint, "coordinator-endpoint", "", "coordinator API endpoint, for example http://10.0.0.1:7000")
	cmd.Flags().StringVar(&listen, "listen", ":8551", "listen address")
	cmd.Flags().DurationVar(&timeout, "timeout", prove.DefaultBudget, "per-proof timeout")
	cmd.Flags().StringVar(&onClusterError, "on-cluster-error", "fail-test", "fail-test answers an error and continues, fail-run exits")
	for _, flag := range []string{"zkvm", "stateless-validator", "elf", "vk", "coordinator-endpoint"} {
		_ = cmd.MarkFlagRequired(flag)
	}
	return cmd
}

func estimateCommand(kind estimate.Kind, short, linkShort, concurrencyUsage string) *cobra.Command {
	var (
		ereTag      string
		elfSource   string
		concurrency int
	)
	cmd := &cobra.Command{
		Use:   kind.Name + " <run-dir | benchmarkoor-config>",
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if concurrency < 1 {
				return fmt.Errorf("concurrency %d is not a positive count", concurrency)
			}
			return kind.Run(cmd.Context(), args[0], ereTag, elfSource, concurrency, cmd.OutOrStdout())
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
			return kind.Link(cmd.Context(), args[0], args[1], cmd.OutOrStdout())
		},
	}, &cobra.Command{
		Use:   "status <run-dir>",
		Short: "Prints as JSON whether the zkvm labels of a run map to an image, and its test, failure, pending, and missing test file counts of the " + kind.Name,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return kind.Status(args[0], cmd.OutOrStdout())
		},
	})
	return cmd
}

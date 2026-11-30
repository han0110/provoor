// Command provoor deploys zkVM proving clusters and forwards benchmark requests to them.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

// Set at build time with -ldflags "-X main.version=<tag>".
var version = "dev"

func main() {
	os.Exit(run())
}

// Cobra prints the error of a failed command.
func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// A second signal kills a cleanup that hangs.
	go func() {
		<-ctx.Done()
		stop()
	}()

	if err := newRoot(slog.New(slog.NewTextHandler(os.Stderr, nil))).ExecuteContext(ctx); err != nil {
		return 1
	}

	return 0
}

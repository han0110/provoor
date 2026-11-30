// Command zisk-supervisor runs the ZisK coordinator and ends it on request.
// The coordinator replays each guest that it has set up to each new worker, and only an end clears that record.
package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	// The readiness probe writes a bare newline to the same port, so any other line leaves the coordinator alone.
	verb = "restart"

	readTimeout = 5 * time.Second
	// The daemon runs its own stop grace in parallel, so a longer window lets the daemon kill the container.
	terminateGrace = 5 * time.Second
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: zisk-supervisor <coordinator command>")
		os.Exit(2)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	port := os.Getenv("RESTART_PORT")
	if port == "" {
		logger.Error("RESTART_PORT must name the port restart requests arrive on")
		os.Exit(2)
	}

	listener, err := net.Listen("tcp", net.JoinHostPort("", port))
	if err != nil {
		logger.Error("listening for restart requests failed", slog.String("port", port), slog.Any("error", err))
		os.Exit(1)
	}

	status, err := run(logger, os.Args[1:], listener)
	if err != nil {
		logger.Error("supervising the coordinator failed", slog.Any("error", err))
		os.Exit(1)
	}

	os.Exit(status)
}

// run reports 1 for a requested end of a clean exit, since the restart policy replaces only a failed container.
func run(logger *slog.Logger, command []string, listener net.Listener) (int, error) {
	var requested atomic.Bool

	cmd := exec.Command(command[0], command[1:]...) //nolint:gosec // The command is the argument list of the container entrypoint.

	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("starting %s: %w", command[0], err)
	}

	// A container stop reaches the coordinator only through this process, or the daemon kills it after its grace.
	signals := make(chan os.Signal, 1)

	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(signals)

	ended := make(chan struct{})

	go func() {
		select {
		case <-signals:
			end(cmd.Process)
		case <-ended:
		}
	}()
	go serve(listener, cmd.Process, &requested, ended)

	status := exitCode(cmd.Wait())

	close(ended)

	if requested.Load() && status == 0 {
		logger.Info("coordinator ended on request")

		status = 1
	}

	return status, nil
}

func serve(listener net.Listener, process *os.Process, requested *atomic.Bool, ended <-chan struct{}) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}

		go answer(conn, process, requested, ended)
	}
}

// answer writes only on a refusal and closes only after the coordinator exits, so a caller that reads end of
// stream finds the record cleared when it reconnects.
func answer(conn net.Conn, process *os.Process, requested *atomic.Bool, ended <-chan struct{}) {
	defer func() { _ = conn.Close() }()

	_ = conn.SetDeadline(time.Now().Add(readTimeout))

	line, err := bufio.NewReader(io.LimitReader(conn, 64)).ReadString('\n')
	if err != nil {
		return
	}

	if strings.TrimSpace(line) != verb {
		_, _ = io.WriteString(conn, "expected the verb "+verb+"\n")

		return
	}

	requested.Store(true)
	end(process)
	<-ended
}

func end(process *os.Process) {
	_ = process.Signal(syscall.SIGTERM)

	time.AfterFunc(terminateGrace, func() { _ = process.Kill() })
}

// exitCode reports a signalled coordinator as 128 plus the signal, the way a shell does.
func exitCode(err error) int {
	if err == nil {
		return 0
	}

	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return 1
	}

	if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}

	return exit.ExitCode()
}

package ereserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/go-connections/nat"

	"github.com/han0110/provoor/pkg/docker"
)

const (
	healthPollInterval = 2 * time.Second

	healthRequestTimeout = 10 * time.Second
	// A zkVM preprocesses the guest before it serves.
	startTimeout = 20 * time.Minute
	// Close removes the container after a cancel, so the removal has its own timeout.
	removeTimeout = 30 * time.Second
)

// Server is a running ere-server container with a goroutine that relays its log. Close removes both.
type Server struct {
	Client
	Name string
	// ImageSHA256 has the form that benchmarkoor records for the client of a run.
	ImageSHA256 string

	host     *docker.Host
	logs     *docker.PrefixWriter
	stopLogs context.CancelFunc
	relayed  chan struct{}
}

// Start runs image on host with elf on its stdin and returns when the server is healthy. The log goes to out
// with the prefix [ere-server], and each failure removes the container.
func Start(ctx context.Context, logger *slog.Logger, host *docker.Host, image string, elf []byte, out *docker.Output) (*Server, error) {
	logger.Info("starting the ere-server", slog.String("image", image))

	if err := host.Pull(ctx, image); err != nil {
		return nil, err
	}

	imageSHA256, err := host.ImageDigest(ctx, image)
	if err != nil {
		return nil, err
	}

	port, err := freePort()
	if err != nil {
		return nil, fmt.Errorf("reserving a port for %s: %w", image, err)
	}

	s := &Server{
		Client:      Client{BaseURL: fmt.Sprintf("http://127.0.0.1:%d", port), HTTP: &http.Client{}},
		Name:        "provoor-estimate-" + strconv.Itoa(port),
		ImageSHA256: imageSHA256,
		host:        host,
		logs:        out.Prefixed("ere-server"),
		relayed:     make(chan struct{}),
	}
	published := nat.Port(strconv.Itoa(port) + "/tcp")
	_, err = host.Ensure(ctx, docker.Container{
		Name: s.Name,
		Role: docker.Estimate,
		Config: &container.Config{
			Image:        image,
			Cmd:          []string{"--port", strconv.Itoa(port), "cpu"},
			ExposedPorts: nat.PortSet{published: {}},
		},
		HostConfig: &container.HostConfig{
			PortBindings: nat.PortMap{published: {{HostIP: "127.0.0.1", HostPort: strconv.Itoa(port)}}},
		},
		Stdin: elf,
	})
	// The relay outlives a cancel of ctx, so it shows the last lines.
	var logsCtx context.Context

	logsCtx, s.stopLogs = context.WithCancel(context.WithoutCancel(ctx))
	go func() {
		defer close(s.relayed)

		_ = host.Logs(logsCtx, s.Name, container.LogsOptions{Follow: true}, s.logs)
	}()

	if err == nil {
		err = s.waitHealthy(ctx)
	}

	if err != nil {
		return nil, errors.Join(err, s.Close())
	}

	return s, nil
}

// Close removes the container and waits for the log relay to end. It is safe to call again after a failure.
func (s *Server) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), removeTimeout)
	defer cancel()

	err := s.host.Remove(ctx, s.Name)
	s.stopLogs()
	<-s.relayed
	s.logs.Flush()

	return err
}

func (s *Server) waitHealthy(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	for {
		err := s.host.CheckRunning(ctx, s.Name)
		if err == nil && s.healthy(ctx) {
			return nil
		}

		if err != nil && ctx.Err() == nil {
			return err
		}

		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return fmt.Errorf("%s did not serve the guest program in %s", s.Name, startTimeout)
			}

			return ctx.Err()
		case <-time.After(healthPollInterval):
		}
	}
}

func (s *Server) healthy(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, healthRequestTimeout)
	defer cancel()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.BaseURL+"/health", http.NoBody)
	if err != nil {
		return false
	}

	response, err := s.HTTP.Do(request)
	if err != nil {
		return false
	}

	_ = response.Body.Close()

	return response.StatusCode == http.StatusOK
}

func freePort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = listener.Close() }()

	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		return 0, fmt.Errorf("listener address %s is not a TCP address", listener.Addr())
	}

	return address.Port, nil
}

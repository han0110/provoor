package ereserver

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/docker/go-connections/nat"

	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/docker/dockertest"
)

const (
	testImage = "ghcr.io/eth-act/ere/ere-server-zisk:0.20.2"
	openvm    = "openvm"
	zisk      = "zisk"
)

// An empty want is an error.
func TestTag(t *testing.T) {
	for _, tc := range []struct {
		zkvm, zkvmVersion string
		withProfile       bool
		want              string
	}{
		{openvm, "v2.1.0-preview", true, "0.19.4"},
		{openvm, "v2.x.0-preview.2", true, "87484e2"},
		{zisk, "v1.2.0-alpha", false, "0.18.0"},
		{zisk, "v1.2.0-alpha", true, ""},
		{zisk, "v1.3.0-alpha", false, "77e2aae"},
		{zisk, "v1.3.0-alpha", true, ""},
		{zisk, "v1.4.0-alpha", true, "0.20.2"},
		{zisk, "v1.5.0-alpha", false, ""},
		{zisk, "1.4.0-alpha", false, ""},
		{"sp1", "v5.2.1", false, ""},
	} {
		if got, err := Tag(tc.zkvm, tc.zkvmVersion, tc.withProfile); got != tc.want || (err == nil) != (tc.want != "") {
			t.Errorf("Tag(%s, %s, %t) = %q, %v, want %q", tc.zkvm, tc.zkvmVersion, tc.withProfile, got, err, tc.want)
		}
	}
}

func TestStart(t *testing.T) {
	daemon := dockertest.New()
	daemon.OnRun(dockertest.ServeOnPort(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})))

	var output bytes.Buffer

	server, err := Start(t.Context(), slog.New(slog.DiscardHandler), docker.New("", daemon), testImage, []byte("guest program"), docker.NewOutput(&output))
	if err != nil {
		t.Fatal(err)
	}

	config, host, _, _ := daemon.Created(server.Name)
	port := strings.TrimPrefix(server.Name, "provoor-estimate-")

	binding := host.PortBindings[nat.Port(port+"/tcp")]
	if config.Image != testImage || !slices.Equal(config.Cmd, []string{"--port", port, "cpu"}) ||
		config.Labels[docker.Label] != string(docker.Estimate) || len(binding) != 1 || binding[0].HostIP != "127.0.0.1" {
		t.Errorf("container %s = %+v, %+v, want the estimate role and a loopback port", server.Name, config, host)
	}

	if got := string(daemon.Stdin(server.Name)); got != "guest program" {
		t.Errorf("stdin = %q, want the guest program", got)
	}

	if !strings.HasPrefix(server.ImageSHA256, "sha256:") {
		t.Errorf("image digest = %q, want a sha256 digest", server.ImageSHA256)
	}
	// A failed remove still ends the log relay, so Close returns.
	daemon.FailAt(daemon.Calls() + 1)

	if err := server.Close(); err == nil {
		t.Error("Close with a failing daemon = nil, want the error")
	}

	if err := server.Close(); err != nil {
		t.Fatal(err)
	}

	if got := daemon.Snapshot(); len(got) != 0 || output.String() != "[ere-server] loading guest\n" {
		t.Errorf("snapshot and output after Close = %v, %q, want empty and the log line", got, output.String())
	}
}

func TestServerRemovedOnStartFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		exit    bool
		cancel  bool
		failAt  int
		wantErr string
		wantIs  error
	}{
		{name: "container exits", exit: true, wantErr: "exited before it was ready, state exited, exit code 1\nunknown elf"},
		// The calls are pull, two image inspects, inspect, create, attach, and start.
		{name: "start fails", failAt: 7, wantErr: "starting provoor-estimate-"},
		{name: "context ends", cancel: true, wantIs: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			daemon := dockertest.New()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			run := dockertest.ServeOnPort(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))

			daemon.OnRun(func(name string, cmd []string) (int, string) {
				if tc.exit {
					return 1, "unknown elf"
				}

				if tc.cancel {
					time.AfterFunc(50*time.Millisecond, cancel)
				}

				return run(name, cmd)
			})

			if tc.failAt > 0 {
				daemon.FailAt(tc.failAt)
			}

			_, err := Start(ctx, slog.New(slog.DiscardHandler), docker.New("", daemon), testImage, []byte("guest program"), docker.NewOutput(io.Discard))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) || tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
				t.Errorf("Start = %v, want %q and %v", err, tc.wantErr, tc.wantIs)
			}

			if got := daemon.Snapshot(); !reflect.DeepEqual(got, map[string]map[string]string{}) {
				t.Errorf("snapshot after a failed Start = %v, want empty", got)
			}
		})
	}
}

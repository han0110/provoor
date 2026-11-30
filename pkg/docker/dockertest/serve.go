package dockertest

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

// ServeOnPort returns the run behavior of a container that logs a line and
// serves handler on the port of its --port argument.
func ServeOnPort(t *testing.T, handler http.Handler) func(string, []string) (int, string) {
	t.Helper()

	return func(_ string, cmd []string) (int, string) {
		listener, err := net.Listen("tcp", "127.0.0.1:"+cmd[1])
		if err != nil {
			t.Error(err)

			return 1, err.Error()
		}

		server := &httptest.Server{Listener: listener, Config: &http.Server{Handler: handler}} //nolint:gosec // a test server on loopback
		server.Start()
		t.Cleanup(server.Close)

		return -1, "loading guest"
	}
}

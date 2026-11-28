package main

import (
	"bufio"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The stand-in coordinators run under sh -c with the marker path as $1. Each
// one sets its trap before it touches the marker, so a request never comes
// before the trap.
const (
	cleanExit = `trap 'touch "$1.ended"; exit 0' TERM; touch "$1"; while :; do sleep 0.1; done`
	crash     = `touch "$1"; exit 7`
	stubborn  = `trap '' TERM; touch "$1"; while :; do sleep 0.1; done`
)

// running starts a supervisor over the stand-in and returns its address and a
// channel carrying the exit code. Cleanup ends the coordinator, so a failing
// test never orphans it.
func running(t *testing.T, script string) (address string, done chan int, marker string) {
	t.Helper()
	marker = filepath.Join(t.TempDir(), "marker")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	done = make(chan int, 1)
	go func() {
		status, _ := run([]string{"sh", "-c", script, "sh", marker}, listener)
		done <- status
		close(done)
	}()
	address = listener.Addr().String()
	t.Cleanup(func() {
		conn, err := net.DialTimeout("tcp", address, time.Second)
		if err != nil {
			return
		}
		_, _ = io.WriteString(conn, verb+"\n")
		_ = conn.Close()
		<-done
	})

	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		if _, err := os.Stat(marker); err == nil {
			return address, done, marker
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the stand-in coordinator never started")
	return "", nil, ""
}

// ask sends one line the way a forwarder does and returns the reply, empty
// when the request landed.
func ask(t *testing.T, address, line string) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatalf("dialing the supervisor: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := io.WriteString(conn, line+"\n"); err != nil {
		t.Fatalf("sending %q: %v", line, err)
	}
	reply, _ := bufio.NewReader(conn).ReadString('\n')
	return strings.TrimSpace(reply)
}

// ended waits for the supervisor to return its status.
func ended(t *testing.T, done chan int) int {
	t.Helper()
	select {
	case status := <-done:
		return status
	case <-time.After(30 * time.Second):
		t.Fatal("the supervisor kept running")
		return 0
	}
}

func TestEnd(t *testing.T) {
	for _, tc := range []struct {
		name, script string
		request      bool
		status       int
	}{
		{"verb ends the coordinator with 1 for the restart policy", cleanExit, true, 1},
		{"crash carries its code", crash, false, 7},
		{"stubborn coordinator is killed", stubborn, true, 128 + int(syscall.SIGKILL)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address, done, marker := running(t, tc.script)
			if tc.request {
				if reply := ask(t, address, verb); reply != "" {
					t.Fatalf("reply = %q, want nothing back on a request that landed", reply)
				}
			}
			if status := ended(t, done); status != tc.status {
				t.Errorf("status = %d, want %d", status, tc.status)
			}
			if _, err := os.Stat(marker + ".ended"); tc.script == cleanExit && err != nil {
				t.Errorf("the coordinator had not exited when the request returned: %v", err)
			}
		})
	}
}

func TestOnlyTheVerbEndsIt(t *testing.T) {
	address, done, _ := running(t, cleanExit)

	if reply := ask(t, address, "hello"); !strings.Contains(reply, verb) {
		t.Errorf("reply = %q, want the verb named", reply)
	}
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()

	select {
	case status := <-done:
		t.Fatalf("the coordinator ended with %d, neither a bare connect nor a wrong verb may end it", status)
	case <-time.After(time.Second):
	}

	ask(t, address, verb)
	ended(t, done)
}

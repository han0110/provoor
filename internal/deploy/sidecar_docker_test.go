//go:build dockergpu

// These tests run the real sidecars against the local Docker daemon. The DCGM
// ones need an NVIDIA GPU and no host engine, since the sidecar embeds one.
//
//	go test ./internal/deploy/ -tags dockergpu -v -timeout 10m
package deploy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/han0110/provoor/internal/docker"
)

// runSidecar removes the sidecar after the test.
func runSidecar(t *testing.T, kind string, interval time.Duration) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	host, err := docker.Dial(ctx, "")
	if err != nil {
		t.Fatalf("dialing the local docker daemon: %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	service := sidecarService(Sidecar{Kind: kind}, interval)
	t.Cleanup(func() { _ = host.Remove(context.Background(), service.Container.Name) })
	if err := startSidecar(ctx, host, service, NewOutput(io.Discard)); err != nil {
		t.Fatalf("starting the %s sidecar: %v", kind, err)
	}
	summaries, err := host.Containers(ctx, docker.Sidecar, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, summary := range summaries {
		if summary.Names[0] == "/"+service.Container.Name {
			return summary.ID
		}
	}
	t.Fatalf("%s is not listed", service.Container.Name)
	return ""
}

func scrapeText(t *testing.T, port int) string {
	t.Helper()
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
	if err != nil {
		t.Fatalf("scraping the sidecar: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// scrapeDCGM returns each series keyed by metric name, dropping the labels,
// which is enough for a single-GPU host.
func scrapeDCGM(t *testing.T) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for _, line := range strings.Split(scrapeText(t, dcgmPort), "\n") {
		name, rest, found := strings.Cut(line, "{")
		if !found || strings.HasPrefix(line, "#") {
			continue
		}
		_, value, found := strings.Cut(rest, "} ")
		if !found {
			continue
		}
		if parsed, err := strconv.ParseFloat(strings.Fields(value)[0], 64); err == nil {
			out[name] = parsed
		}
	}
	return out
}

func TestDCGMSidecarPublishesEveryFieldAndNoHostname(t *testing.T) {
	runSidecar(t, sidecarDCGM, 100*time.Millisecond)
	// The profiling watch warms up over the first seconds.
	time.Sleep(15 * time.Second)

	text := scrapeText(t, dcgmPort)
	if strings.Contains(text, "hostname=") {
		t.Error("the scrape carries a hostname label")
	}
	series := scrapeDCGM(t)
	for _, line := range strings.Split(strings.TrimSpace(string(dcgmFields)), "\n") {
		name := strings.TrimSpace(strings.Split(line, ",")[0])
		if _, ok := series[name]; !ok {
			t.Errorf("field %s is absent from the scrape", name)
		}
	}
}

// TestStartSidecarKeepsOrReplaces checks that a second start keeps a sidecar
// of the same specification and replaces one of another interval.
func TestStartSidecarKeepsOrReplaces(t *testing.T) {
	first := runSidecar(t, sidecarDCGM, time.Second)
	if kept := runSidecar(t, sidecarDCGM, time.Second); kept != first {
		t.Error("the second start replaced a sidecar of the same specification")
	}
	if replaced := runSidecar(t, sidecarDCGM, 2*time.Second); replaced == first {
		t.Error("the start with another interval kept the old sidecar")
	}
}

// TestNodeSidecarReportsTheMachine checks that /proc inside the container
// still describes the machine, since the sidecar mounts nothing from the host.
func TestNodeSidecarReportsTheMachine(t *testing.T) {
	runSidecar(t, sidecarNode, 0)
	text := scrapeText(t, nodePort)

	memTotal := regexp.MustCompile(`(?m)^node_memory_MemTotal_bytes (\S+)$`).FindStringSubmatch(text)
	if memTotal == nil {
		t.Fatal("the scrape carries no node_memory_MemTotal_bytes")
	}
	got, err := strconv.ParseFloat(memTotal[1], 64)
	if err != nil {
		t.Fatal(err)
	}
	if want := hostMemTotalBytes(t); got != want {
		t.Errorf("memory total reads %v, want the host's %v", got, want)
	}
	cpus := regexp.MustCompile(`(?m)^node_cpu_seconds_total\{cpu="(\d+)",mode="idle"\}`).FindAllStringSubmatch(text, -1)
	if len(cpus) != runtime.NumCPU() {
		t.Errorf("the scrape names %d processors, want the host's %d", len(cpus), runtime.NumCPU())
	}
	for _, family := range []string{"node_filesystem_", "node_disk_", "node_network_"} {
		if strings.Contains(text, family) {
			t.Errorf("the scrape carries %s series, want only the processor and memory collectors", family)
		}
	}
	if strings.Contains(text, "hostname=") {
		t.Error("the scrape carries a hostname label")
	}
}

func hostMemTotalBytes(t *testing.T) float64 {
	t.Helper()
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if fields := strings.Fields(line); len(fields) == 3 && fields[0] == "MemTotal:" {
			kb, err := strconv.ParseFloat(fields[1], 64)
			if err != nil {
				t.Fatal(err)
			}
			return kb * 1024
		}
	}
	t.Fatal("no MemTotal in /proc/meminfo")
	return 0
}

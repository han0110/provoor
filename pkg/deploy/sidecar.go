package deploy

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"

	"github.com/han0110/provoor/pkg/docker"
)

// 4.8.3 is the first exporter with the DCGM_FI_PROF_*_TOTAL fields, and it is distroless only.
const (
	dcgmImage      = "nvcr.io/nvidia/k8s/dcgm-exporter:4.6.0-4.8.3-distroless"
	dcgmPort       = 9401
	dcgmFieldsPath = "/etc/dcgm-exporter/provoor.csv"
	nodeImage      = "quay.io/prometheus/node-exporter:v1.12.1"
	nodePort       = 9402
)

// An exporter that cannot serve exits within a second.
const sidecarStable = 5 * time.Second

// The scraper subtracts counter rows and averages gauge rows.
//
//go:embed dcgm-fields.csv
var dcgmFields []byte

var sidecarPrefix = map[string]string{
	sidecarDCGM: "provoor-dcgm-",
	sidecarNode: "provoor-node-",
}

func sidecarServices(t Telemetry, stable time.Duration) []Service {
	services := make([]Service, len(t.Sidecars))
	for i, sidecar := range t.Sidecars {
		services[i] = sidecarService(sidecar, t.interval(), stable)
	}

	return services
}

// Host networking reaches a loopback DCGM engine.
func sidecarService(sidecar Sidecar, interval, stable time.Duration) Service {
	name := sidecarName(sidecar.Kind, docker.HostName(sidecar.SSH))
	hostConfig := &container.HostConfig{
		NetworkMode:   "host",
		RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyUnlessStopped},
		CapDrop:       []string{"ALL"},
		SecurityOpt:   []string{"no-new-privileges"},
		LogConfig:     Journald(name),
	}

	c := docker.Container{Name: name, Role: docker.Sidecar, HostConfig: hostConfig}
	if sidecar.Kind == sidecarNode {
		hostConfig.ReadonlyRootfs = true
		c.Config = &container.Config{
			Image: nodeImage,
			Cmd: []string{
				"--web.listen-address=:" + strconv.Itoa(nodePort),
				"--collector.disable-defaults",
				"--collector.cpu",
				"--collector.meminfo",
			},
		}
	} else {
		cmd := []string{
			"-f", dcgmFieldsPath,
			"-a", ":" + strconv.Itoa(dcgmPort),
			"-c", strconv.Itoa(int(interval.Milliseconds())),
			// The startup check runs ldconfig, which the distroless image lacks.
			"--disable-startup-validate",
			// No hostname reaches the published results.
			"--no-hostname",
		}
		user := "" // The embedded engine runs as root for the driver device nodes.

		if sidecar.NVHostEngine != "" {
			cmd = append(cmd, "-r", sidecar.NVHostEngine)
			user = "65534:65534"
		} else {
			hostConfig.CapAdd = []string{"SYS_ADMIN"}
			hostConfig.DeviceRequests = []container.DeviceRequest{{Count: -1, Capabilities: [][]string{{"gpu"}}}}
		}
		// Docker refuses to copy the field list into a read-only root filesystem.
		c.Config = &container.Config{Image: dcgmImage, User: user, Cmd: cmd}
		c.Files = map[string][]byte{dcgmFieldsPath: dcgmFields}
	}
	// The exporter images are distroless, so no port probe runs in them.
	return Service{Host: sidecar.SSH, Label: name, Container: c, Ready: docker.Probe{Stable: stable}, Timeout: 3 * stable}
}

func sidecarName(kind, node string) string {
	var b strings.Builder
	b.WriteString(sidecarPrefix[kind])

	for _, r := range node {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '.', r == '-':
			b.WriteRune(r)
		default:
			b.WriteRune('-')
		}
	}

	return b.String()
}

// A created sidecar that fails is removed, so the restart policy keeps no crash loop.
// A failed pull matters only when the host lacks the image.
func (e *Engine) startSidecar(ctx context.Context, host *docker.Host, service *Service) error {
	pullErr := host.Pull(ctx, service.Container.Config.Image)

	created, err := e.start(ctx, host, service)
	if errors.Is(err, docker.ErrSpecChanged) {
		if err = host.Remove(ctx, service.Container.Name); err == nil {
			created, err = e.start(ctx, host, service)
		}
	}

	if err != nil && created {
		err = errors.Join(err, host.Remove(ctx, service.Container.Name))
	}

	if err != nil {
		return errors.Join(err, pullErr)
	}

	return nil
}

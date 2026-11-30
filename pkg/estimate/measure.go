package estimate

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"

	"golang.org/x/sync/errgroup"

	"github.com/han0110/provoor/pkg/docker"
	"github.com/han0110/provoor/pkg/ereserver"
)

// progressInterval is the number of measured tests between two saves.
const progressInterval = 50

// progress is the measurement of one result. The mirror is the estimate that a profile also writes at its id.
type progress struct {
	Kind
	dial           func(ctx context.Context, ssh string) (*docker.Host, error)
	logger         *slog.Logger
	resultsDir, id string
	result, mirror *artifact
	// output receives the relayed ere-server log.
	output io.Writer
}

type job struct {
	name  string
	stdin []byte
}

type outcome struct {
	name  string
	cost  *ereserver.CostEstimation
	guest *ereserver.GuestError
}

// complete measures each pending test of names. prepare returns the fixtures directory and runs only when a test
// is pending.
func (p *progress) complete(ctx context.Context, names []string, elf []byte, prepare func() (string, error), concurrency int) error {
	if p.profile {
		for _, name := range names {
			if !filepath.IsLocal(sanitizeResultPath(name)) {
				return fmt.Errorf("test name %q is not a local path", name)
			}
		}
	}

	if err := p.readMirror(); err != nil {
		return err
	}

	sources, err := p.reuse(names)
	if err != nil {
		return err
	}

	pending := pendingTests(names, p.result)
	if len(pending) == 0 {
		err = p.linkPprofs(sources)
		if err != nil {
			return err
		}

		err = p.save()
		if err != nil {
			return err
		}

		p.logger.Info("nothing to do")

		return nil
	}

	fixtures, err := prepare()
	if err != nil {
		return err
	}

	host, err := p.dial(ctx, "")
	if err != nil {
		return err
	}

	defer func() { _ = host.Close() }()

	server, err := ereserver.Start(ctx, p.logger, host, p.result.Image, elf, docker.NewOutput(p.output))
	if err != nil {
		return err
	}

	defer func() {
		if closeErr := server.Close(); closeErr != nil {
			p.logger.Warn("removing the ere-server failed", slog.String("container", server.Name), slog.Any("error", closeErr))
		}
	}()

	p.result.ImageSHA256 = server.ImageSHA256
	if err := p.linkPprofs(sources); err != nil {
		return err
	}

	p.logger.Info("measuring tests", slog.Int("pending", len(pending)), slog.String("image", p.result.Image))

	return p.measureAll(ctx, &server.Client, fixtures, pending, concurrency)
}

func (p *progress) measureAll(ctx context.Context, client *ereserver.Client, fixtures string, pending map[string]struct{}, concurrency int) error {
	jobs, outcomes := make(chan job), make(chan outcome)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		defer close(jobs)

		return walkFixtures(ctx, fixtures, pending, jobs)
	})

	for range concurrency {
		group.Go(func() error {
			for input := range jobs {
				cost, err := p.measure(ctx, client, input)

				var guest *ereserver.GuestError
				if err != nil && !errors.As(err, &guest) {
					return fmt.Errorf("%s %s: %w", p.Name, input.name, err)
				}

				outcomes <- outcome{name: input.name, cost: cost, guest: guest}
			}

			return nil
		})
	}

	var groupErr error
	go func() {
		groupErr = group.Wait()

		close(outcomes)
	}()

	// The loop drains every outcome, so a worker never blocks on its send.
	measured, failed := 0, 0

	var saveErr error

	for done := range outcomes {
		measured++

		if done.guest != nil {
			failed++
			p.result.Failures[done.name] = done.guest.Message
		} else {
			p.result.Tests[done.name] = done.cost
		}

		if saveErr != nil || measured%progressInterval != 0 {
			continue
		}

		p.logger.Info("measured", slog.Int("done", measured), slog.Int("total", len(pending)))

		if saveErr = p.save(); saveErr != nil {
			cancel()
		}
	}

	if saveErr != nil {
		return saveErr
	}
	// An estimate without any record saves nothing.
	if len(p.result.Tests)+len(p.result.Failures) == 0 {
		return groupErr
	}

	if err := errors.Join(groupErr, p.save()); err != nil {
		return err
	}

	p.logger.Info("measured all tests", slog.Int("measured", measured), slog.Int("failed", failed))

	return nil
}

// measure of a profile writes the pprof file before the record that names it.
func (p *progress) measure(ctx context.Context, client *ereserver.Client, input job) (*ereserver.CostEstimation, error) {
	if !p.profile {
		return client.ExecuteEstimatedCost(ctx, input.stdin)
	}

	profiled, err := client.Profile(ctx, input.stdin)
	if err != nil {
		return nil, err
	}

	var compressed bytes.Buffer

	writer := gzip.NewWriter(&compressed)
	_, _ = writer.Write(profiled.Pprof)
	_ = writer.Close()

	if err := writeFile(p.pprofPath(p.resultsDir, p.id, input.name), compressed.Bytes()); err != nil {
		return nil, err
	}
	// A copy keeps the pprof profile out of the artifact memory.
	cost := profiled.CostEstimation

	return &cost, nil
}

// pendingTests treats a recorded failure as final, since it is a guest exit on the input of the test.
func pendingTests(names []string, result *artifact) map[string]struct{} {
	pending := map[string]struct{}{}

	for _, name := range names {
		_, measured := result.Tests[name]

		_, failed := result.Failures[name]
		if !measured && !failed {
			pending[name] = struct{}{}
		}
	}

	return pending
}

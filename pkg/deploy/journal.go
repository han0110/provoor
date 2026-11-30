package deploy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/han0110/provoor/pkg/docker"
)

const (
	// Matches the stamp of docker logs --timestamps.
	journalTimeFormat = "2006-01-02T15:04:05.000000000Z07:00"
	journalFields     = "MESSAGE,CONTAINER_PARTIAL_MESSAGE"
	journalLineLimit  = 1 << 20
)

type window struct{ since, until time.Time }

// Dump writes the journal of each container of b in the time window of runDir into runDir, one file for
// each container. Dump needs no Docker access, so it works after down.
func (e *Engine) Dump(ctx context.Context, b Backend, runDir string, sudo bool, w io.Writer) error {
	span, err := runWindow(runDir)
	if err != nil {
		return err
	}

	out := docker.NewOutput(w)
	deployed := b.Containers()

	return joined(len(deployed), func(i int) error {
		return e.dumpJournal(ctx, deployed[i], runDir, span, sudo, out)
	})
}

func runWindow(dir string) (window, error) {
	path := filepath.Join(dir, "config.json")

	data, err := os.ReadFile(path)
	if err != nil {
		return window{}, fmt.Errorf("reading the run window: %w", err)
	}

	var parsed struct {
		Timestamp    int64 `json:"timestamp"`
		TimestampEnd int64 `json:"timestamp_end"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return window{}, fmt.Errorf("parsing %s: %w", path, err)
	}

	if parsed.Timestamp == 0 {
		return window{}, fmt.Errorf("%s carries no timestamp, pass the directory of a benchmarkoor run", path)
	}

	until := time.Now()
	if parsed.TimestampEnd != 0 {
		until = time.Unix(parsed.TimestampEnd, 0)
	}

	return window{since: time.Unix(parsed.Timestamp, 0), until: until}, nil
}

func (e *Engine) dumpJournal(ctx context.Context, deployed Deployed, dir string, span window, sudo bool, out *docker.Output) (err error) {
	name := deployed.Label + ".log"
	path := filepath.Join(dir, name)

	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("creating %s: %w", path, err)
	}

	defer func() {
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}

		if err != nil {
			_ = os.Remove(path)
		}
	}()

	argv := journalCommand(deployed.Host, deployed.Name, span, sudo)
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...) //nolint:gosec // argv is journalctl, or ssh to a destination of the configuration
	reported := out.Prefixed(deployed.Label)
	cmd.Stderr = reported

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("reading the journal of %s on %s: %w", deployed.Name, docker.HostName(deployed.Host), err)
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("reading the journal of %s on %s: %w", deployed.Name, docker.HostName(deployed.Host), err)
	}

	lines, writeErr := writeJournal(stdout, file)
	// A decoder that stopped early leaves the command blocked on the pipe.
	_, _ = io.Copy(io.Discard, stdout)
	waitErr := cmd.Wait()

	reported.Flush()

	if waitErr != nil {
		return fmt.Errorf("reading the journal of %s on %s: %w", deployed.Name, docker.HostName(deployed.Host), waitErr)
	}

	if writeErr != nil {
		return fmt.Errorf("writing %s: %w", name, writeErr)
	}

	e.logger.Info("Journal written",
		slog.String("host", docker.HostName(deployed.Host)),
		slog.String("service", deployed.Label),
		slog.String("file", name),
		slog.Int("lines", lines),
	)

	return nil
}

// The json output nulls a message over 4 KiB without --all, and --quiet keeps notes off the stream.
func journalCommand(destination, name string, span window, sudo bool) []string {
	args := []string{
		"journalctl", "--quiet", "--all", "-o", "json", "--utc", "--no-pager",
		"--output-fields=" + journalFields,
		"CONTAINER_NAME=" + name,
		"--since", fmt.Sprintf("@%d", span.since.Unix()),
		"--until", fmt.Sprintf("@%d", span.until.Unix()),
	}
	if destination == "" {
		return args
	}

	if sudo {
		args = append([]string{"sudo", "-n"}, args...)
	}

	return append(append([]string{"ssh"}, sshArgs(destination)...), args...)
}

func sshArgs(destination string) []string {
	target := strings.TrimPrefix(destination, "ssh://")
	at := strings.LastIndex(target, "@")
	host := target[at+1:]

	colon := strings.LastIndex(host, ":")
	if colon < 0 {
		return []string{target}
	}

	return []string{"-p", host[colon+1:], target[:at+1] + host[:colon]}
}

// The journald driver splits a long line over entries, which join under the time of the first.
func writeJournal(r io.Reader, w io.Writer) (int, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, journalLineLimit)

	lines := 0

	var (
		pending strings.Builder
		start   time.Time
	)

	flush := func() error {
		if _, err := fmt.Fprintf(w, "%s %s\n", start.Format(journalTimeFormat), pending.String()); err != nil {
			return err
		}

		pending.Reset()

		lines++

		return nil
	}

	for scanner.Scan() {
		var entry struct {
			Realtime string          `json:"__REALTIME_TIMESTAMP"`      //nolint:tagliatelle // a journald field name
			Message  json.RawMessage `json:"MESSAGE"`                   //nolint:tagliatelle // a journald field name
			Partial  string          `json:"CONTAINER_PARTIAL_MESSAGE"` //nolint:tagliatelle // a journald field name
		}
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			return lines, fmt.Errorf("parsing the journal entry %s: %w", scanner.Bytes(), err)
		}

		message, err := journalMessage(entry.Message)
		if err != nil {
			return lines, err
		}

		if pending.Len() == 0 {
			if start, err = journalTime(entry.Realtime); err != nil {
				return lines, err
			}
		}

		pending.WriteString(message)

		if entry.Partial == "true" {
			continue
		}

		if err := flush(); err != nil {
			return lines, err
		}
	}

	if err := scanner.Err(); err != nil {
		return lines, err
	}

	if pending.Len() > 0 {
		return lines, flush()
	}

	return lines, nil
}

// A MESSAGE that is not valid UTF-8 is an array of byte values.
func journalMessage(raw json.RawMessage) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}

	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text, nil
	}

	var values []int
	if err := json.Unmarshal(raw, &values); err != nil {
		return "", fmt.Errorf("parsing the journal message %s: %w", raw, err)
	}

	line := make([]byte, len(values))
	for i, value := range values {
		line[i] = byte(value) //nolint:gosec // journald writes each byte as a value from 0 to 255
	}

	return string(line), nil
}

func journalTime(realtime string) (time.Time, error) {
	microseconds, err := strconv.ParseInt(realtime, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("parsing the journal timestamp %q: %w", realtime, err)
	}

	return time.UnixMicro(microseconds).UTC(), nil
}

package deploy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/han0110/provoor/internal/docker"
)

// journalTimeFormat matches the stamp of docker logs --timestamps.
const journalTimeFormat = "2006-01-02T15:04:05.000000000Z07:00"

const journalFields = "MESSAGE,CONTAINER_PARTIAL_MESSAGE"

const journalLineLimit = 1 << 20

// Dump needs no Docker access, so it works after down.
func Dump(ctx context.Context, b Backend, runDir string, sudo bool, w io.Writer) error {
	since, until, err := runWindow(runDir)
	if err != nil {
		return err
	}
	out := NewOutput(w)
	deployed := b.Containers()
	return joined(len(deployed), func(i int) error {
		return dumpJournal(ctx, deployed[i], runDir, since, until, sudo, out)
	})
}

func runWindow(dir string) (time.Time, time.Time, error) {
	path := filepath.Join(dir, "config.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	var parsed struct {
		Timestamp    int64 `json:"timestamp"`
		TimestampEnd int64 `json:"timestamp_end"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("parsing %s: %w", path, err)
	}
	if parsed.Timestamp == 0 {
		return time.Time{}, time.Time{}, fmt.Errorf("%s carries no timestamp", path)
	}
	until := time.Now()
	if parsed.TimestampEnd != 0 {
		until = time.Unix(parsed.TimestampEnd, 0)
	}
	return time.Unix(parsed.Timestamp, 0), until, nil
}

func dumpJournal(ctx context.Context, deployed Deployed, dir string, since, until time.Time, sudo bool, out *Output) (err error) {
	name := deployed.Label + ".log"
	path := filepath.Join(dir, name)
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(path)
		}
	}()

	command, args := journalCommand(deployed.Host, deployed.Name, since, until, sudo)
	cmd := exec.CommandContext(ctx, command, args...)
	reported := out.Prefixed(deployed.Label)
	cmd.Stderr = reported
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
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
	out.Printf("[%s] %s, %d lines", deployed.Label, name, lines)
	return nil
}

// The json output nulls a message over 4 KiB without --all, and --quiet keeps notes off the stream.
func journalCommand(destination, name string, since, until time.Time, sudo bool) (string, []string) {
	args := []string{
		"journalctl", "--quiet", "--all", "-o", "json", "--utc", "--no-pager",
		"--output-fields=" + journalFields,
		"CONTAINER_NAME=" + name,
		"--since", fmt.Sprintf("@%d", since.Unix()),
		"--until", fmt.Sprintf("@%d", until.Unix()),
	}
	if destination == "" {
		return args[0], args[1:]
	}
	if sudo {
		args = append([]string{"sudo", "-n"}, args...)
	}
	return "ssh", append(sshArgs(destination), args...)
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
	var pending strings.Builder
	var start time.Time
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
			Realtime string          `json:"__REALTIME_TIMESTAMP"`
			Message  json.RawMessage `json:"MESSAGE"`
			Partial  string          `json:"CONTAINER_PARTIAL_MESSAGE"`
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
		line[i] = byte(value)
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

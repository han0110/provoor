package deploy

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestWriteJournal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries []string
		want    string
	}{
		{
			name: "messages",
			entries: []string{
				`{"__REALTIME_TIMESTAMP":"1788681922123456","MESSAGE":"a plain line"}`,
				// A line that is not valid UTF-8 arrives as an array of byte values.
				`{"__REALTIME_TIMESTAMP":"1788681922200000","MESSAGE":[104,105,255]}`,
				// The journald driver splits a long line over entries and marks each
				// part but the last.
				`{"__REALTIME_TIMESTAMP":"1788681922300000","MESSAGE":"first half ","CONTAINER_PARTIAL_MESSAGE":"true"}`,
				`{"__REALTIME_TIMESTAMP":"1788681922350000","MESSAGE":"second half ","CONTAINER_PARTIAL_MESSAGE":"true"}`,
				`{"__REALTIME_TIMESTAMP":"1788681922400000","MESSAGE":"and the rest"}`,
				`{"__REALTIME_TIMESTAMP":"1788681922500000"}`,
			},
			want: "2026-09-06T08:05:22.123456000Z a plain line\n" +
				"2026-09-06T08:05:22.200000000Z hi\xff\n" +
				"2026-09-06T08:05:22.300000000Z first half second half and the rest\n" +
				"2026-09-06T08:05:22.500000000Z \n",
		},
		{
			name:    "partial tail",
			entries: []string{`{"__REALTIME_TIMESTAMP":"1788681922123456","MESSAGE":"cut off","CONTAINER_PARTIAL_MESSAGE":"true"}`},
			want:    "2026-09-06T08:05:22.123456000Z cut off\n",
		},
	} {
		var buf bytes.Buffer
		lines, err := writeJournal(strings.NewReader(strings.Join(tc.entries, "\n")+"\n"), &buf)
		if err != nil || buf.String() != tc.want || lines != strings.Count(tc.want, "\n") {
			t.Errorf("%s, journal = %d lines %q, %v, want %q", tc.name, lines, buf.String(), err, tc.want)
		}
	}
}

func TestJournalCommand(t *testing.T) {
	since := time.Unix(1788681922, 0)
	until := time.Unix(1788685522, 0)
	wantArgs := []string{
		"journalctl", "--quiet", "--all", "-o", "json", "--utc", "--no-pager",
		"--output-fields=MESSAGE,CONTAINER_PARTIAL_MESSAGE",
		"CONTAINER_NAME=zisk-worker",
		"--since", "@1788681922",
		"--until", "@1788685522",
	}
	wantSudo := append([]string{"sudo", "-n"}, wantArgs...)

	// The local journal is read as the user, whatever sudo says.
	for _, sudo := range []bool{false, true} {
		name, args := journalCommand("", "zisk-worker", since, until, sudo)
		if name != "journalctl" || !slices.Equal(args, wantArgs[1:]) {
			t.Errorf("local command with sudo %t = %s %v, want journalctl %v", sudo, name, args, wantArgs[1:])
		}
	}
	for destination, wantSSH := range map[string][]string{
		"node1":                    {"node1"},
		"ssh://user@10.0.0.1:2222": {"-p", "2222", "user@10.0.0.1"},
		"ssh://10.0.0.1:2222":      {"-p", "2222", "10.0.0.1"},
	} {
		name, args := journalCommand(destination, "zisk-worker", since, until, false)
		if name != "ssh" || !slices.Equal(args, append(wantSSH, wantArgs...)) {
			t.Errorf("command for %q = %s %v, want ssh %v", destination, name, args, append(wantSSH, wantArgs...))
		}
		name, args = journalCommand(destination, "zisk-worker", since, until, true)
		if name != "ssh" || !slices.Equal(args, append(wantSSH, wantSudo...)) {
			t.Errorf("sudo command for %q = %s %v, want ssh %v", destination, name, args, append(wantSSH, wantSudo...))
		}
	}
}

func TestRunWindow(t *testing.T) {
	// An unfinished run carries no end, so the window reaches the present.
	now := time.Now().Unix()
	for config, wantUntil := range map[string]int64{
		`{"timestamp":1788681922,"timestamp_end":1788685522}`: 1788685522,
		`{"timestamp":1788681922}`:                            now,
		`{"suite_hash":"dfad8a20"}`:                           0,
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(config), 0o644); err != nil {
			t.Fatal(err)
		}
		slack := int64(0)
		if wantUntil == now {
			slack = 60
		}
		since, until, err := runWindow(dir)
		if wantUntil == 0 && err == nil || wantUntil != 0 && (err != nil || since.Unix() != 1788681922 || max(until.Unix()-wantUntil, wantUntil-until.Unix()) > slack) {
			t.Errorf("window of %s = %s to %s, %v, want until %d", config, since, until, err, wantUntil)
		}
	}
}

// TestDump runs a journalctl stand-in that answers the coordinator with two
// entries and fails each worker, whose file must not remain.
func TestDump(t *testing.T) {
	binDir := t.TempDir()
	script := `#!/bin/sh
case "$*" in
*CONTAINER_NAME=toy-coordinator*)
	echo '{"__REALTIME_TIMESTAMP":"1788681922123456","MESSAGE":"first"}'
	echo '{"__REALTIME_TIMESTAMP":"1788681923000000","MESSAGE":"second"}'
	;;
*)
	echo 'no journal for you' >&2
	exit 1
	;;
esac
`
	if err := os.WriteFile(filepath.Join(binDir, "journalctl"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"timestamp":1788681922,"timestamp_end":1788685522}`), 0o644); err != nil {
		t.Fatal(err)
	}
	b := newToy()
	b.cfg.Coordinator.SSH = ""
	b.cfg.Workers = []Worker{{}}

	var out bytes.Buffer
	err := Dump(t.Context(), b, dir, false, &out)
	if err == nil || !strings.Contains(err.Error(), "toy-worker") {
		t.Fatalf("Dump = %v, want the worker failure", err)
	}
	journal, err := os.ReadFile(filepath.Join(dir, "coordinator.log"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "2026-09-06T08:05:22.123456000Z first\n2026-09-06T08:05:23.000000000Z second\n"; string(journal) != want {
		t.Errorf("coordinator.log = %q, want %q", journal, want)
	}
	if _, err := os.Stat(filepath.Join(dir, "worker_0-gpu_0.log")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("worker_0-gpu_0.log stat = %v, want it absent after the failure", err)
	}
	lines := strings.Split(strings.TrimRight(out.String(), "\n"), "\n")
	slices.Sort(lines)
	if want := []string{"[coordinator] coordinator.log, 2 lines", "[worker_0-gpu_0] no journal for you"}; !slices.Equal(lines, want) {
		t.Errorf("out =\n%v\nwant\n%v", lines, want)
	}
}

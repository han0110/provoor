package openvm

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The service golden shows an even split, so the case leaves a remainder.
func TestCpusetCPUs(t *testing.T) {
	if got := cpusetCPUs(1, 2, 31); got != "15-30" {
		t.Errorf("cpusetCPUs(1, 2, 31) = %q, want the remainder on the last worker 15-30", got)
	}
}

// The service golden shows the default prover knobs, so the case sets each.
func TestTOMLCarriesTheSetKnobs(t *testing.T) {
	cfg := minimal(t)
	cfg.Prover = ProverConfig{AppProvers: 4, LeafProvers: 3, InternalProvers: 5, SegmentMemory: 1 << 30, TimeoutSecs: 1800}

	counts := []string{"max_app_provers = 4", "max_leaf_provers = 3", "max_internal_provers = 5"}
	for name, tc := range map[string]struct {
		toml string
		want []string
	}{
		"manager": {managerTOML(cfg), append(counts, "timeout_secs = 1800")},
		"worker":  {workerTOML(cfg, cfg.Workers[1], 1), append(counts, "default_segment_memory = 1073741824")},
	} {
		for _, want := range tc.want {
			if !strings.Contains(tc.toml, want) {
				t.Errorf("%s toml lacks %q\n%s", name, want, tc.toml)
			}
		}
	}
}

// The stub mv logs each destination, so the test sees the install order. The image of 2.1.0-preview
// writes baseline.bin, which its manager serves from the program directory.
func TestKeygenScript(t *testing.T) {
	const (
		convertFixtures = `#!/bin/sh
[ "$FAIL" = 1 ] && exit 1
while [ "$1" != --output-dir ]; do shift; done
for file in program.vmexe app_pk agg_stark_pk "$KEY"; do echo new > "$2/$file"; done
`
		mv = `#!/bin/sh
echo "$2" >> "$MV_LOG"
exec /bin/mv "$@"
`
	)

	for _, tc := range []struct {
		key  string
		fail bool
	}{
		{"program_vk.bin", false},
		{"baseline.bin", false},
		{"program_vk.bin", true},
	} {
		dir := t.TempDir()
		artifacts := filepath.Join(dir, "artifacts")

		bin := filepath.Join(dir, "bin")
		for path, content := range map[string]string{
			filepath.Join(dir, "convert_fixtures"): convertFixtures,
			filepath.Join(bin, "mv"):               mv,
			filepath.Join(artifacts, "app_pk"):     "old\n",
		} {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}

			if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
				t.Fatal(err)
			}
		}

		mvLog := filepath.Join(dir, "mv.log")
		cmd := exec.Command("bash", "-c", keygenScript)
		cmd.Dir = dir

		cmd.Env = append(os.Environ(),
			"PATH="+bin+":"+os.Getenv("PATH"), "TMPDIR="+dir, "MV_LOG="+mvLog, "KEY="+tc.key,
			"ARTIFACTS_DIR="+artifacts, "PROGRAM_NAME=program-x", "PROGRAM_VERSION=0", "GUEST_ELF=/guest.elf")
		if tc.fail {
			cmd.Env = append(cmd.Env, "FAIL=1")
		}

		output, err := cmd.CombinedOutput()
		verifyingKey := filepath.Join(artifacts, "vk", "program-x.app_vm_vk.bin")

		_, statErr := os.Stat(verifyingKey)
		if tc.fail {
			if err == nil || statErr == nil {
				t.Errorf("a failed convert_fixtures gives err %v and a verifying key stat error %v, want both", err, statErr)
			}

			continue
		}

		if err != nil {
			t.Fatalf("keygen.sh = %v\n%s", err, output)
		}

		installs, err := os.ReadFile(mvLog)
		if err != nil {
			t.Fatal(err)
		}

		lines := strings.Fields(string(installs))
		if lines[len(lines)-1] != verifyingKey {
			t.Errorf("installs = %v, want %s last", lines, verifyingKey)
		}

		baseline := filepath.Join(artifacts, "programs", "program-x", "0", "baseline.bin")
		if tc.key == "baseline.bin" && !slices.Contains(lines, baseline) {
			t.Errorf("installs = %v, want %s for the manager of 2.1.0-preview", lines, baseline)
		}

		if pk, err := os.ReadFile(filepath.Join(artifacts, "app_pk")); err != nil || string(pk) != "old\n" {
			t.Errorf("app_pk = %q, %v, want the present key kept", pk, err)
		}
	}
}

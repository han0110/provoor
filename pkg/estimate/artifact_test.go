package estimate

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethpandaops/benchmarkoor/pkg/config"
	"github.com/han0110/provoor/pkg/ereserver"
)

func TestWriteArtifact(t *testing.T) {
	peakHeapBytes := uint64(4096)
	path := filepath.Join(t.TempDir(), "result.estimate.json")
	writeTestArtifact(t, path, &artifact{
		Timestamp:   1790390784,
		SuiteHash:   suiteHash,
		Instance:    instance{ID: "reth-zisk", Client: "provoor"},
		Metadata:    config.MetadataConfig{Labels: map[string]string{zkvmLabel: zisk}},
		Zkvm:        zisk,
		Image:       "ghcr.io/eth-act/ere/ere-server-zisk:0.19.2",
		ImageSHA256: "sha256:8f2c",
		Command:     []string{command, Estimate.Name},
		ELFURL:      guestELF,
		ELFSHA256:   "1b0d",
		Tests:       map[string]*ereserver.CostEstimation{okTest: {Cost: map[string]uint64{costMain: 1}, PeakHeapBytes: &peakHeapBytes}},
		Failures:    map[string]string{failTest: guestPanicked},
	})
	want := `{"timestamp":1790390784,"suite_hash":"f585281e3fea89a8","instance":{"id":"reth-zisk","client":"provoor"},` +
		`"metadata":{"labels":{"zkvm":"zisk"}},"zkvm":"zisk","image":"ghcr.io/eth-act/ere/ere-server-zisk:0.19.2",` +
		`"image_sha256":"sha256:8f2c","command":["provoor","estimate"],"elf_url":"guest.elf","elf_sha256":"1b0d",` +
		`"tests":{"` + okTest + `":{"cost":{"main":1},"peak_heap_bytes":4096}},"failures":{"` + failTest + `":"guest panicked"}}`

	var indented bytes.Buffer

	_ = json.Indent(&indented, []byte(want), "", "  ")
	if written, err := os.ReadFile(path); err != nil || string(written) != indented.String()+"\n" {
		t.Errorf("artifact = %s, %v, want %s", written, err, indented.String())
	}
}

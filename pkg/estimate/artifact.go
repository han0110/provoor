package estimate

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/ethpandaops/benchmarkoor/pkg/config"

	"github.com/han0110/provoor/pkg/ereserver"
)

// artifact is the result file that the benchmarkoor UI reads. Its JSON keys are a contract with the UI.
// It never holds extra_args, since they carry rig addresses.
type artifact struct {
	Timestamp   int64                                `json:"timestamp"`
	SuiteHash   string                               `json:"suite_hash"`
	Instance    instance                             `json:"instance"`
	Metadata    config.MetadataConfig                `json:"metadata"`
	Zkvm        string                               `json:"zkvm"`
	Image       string                               `json:"image"`
	ImageSHA256 string                               `json:"image_sha256,omitempty"`
	Command     []string                             `json:"command,omitempty"`
	ELFURL      string                               `json:"elf_url"`
	ELFSHA256   string                               `json:"elf_sha256"`
	Tests       map[string]*ereserver.CostEstimation `json:"tests"`
	Failures    map[string]string                    `json:"failures,omitempty"`
}

type instance struct {
	ID     string `json:"id"`
	Client string `json:"client"`
}

func sameEstimation(a, b *artifact) bool {
	return a.Image == b.Image && a.ELFSHA256 == b.ELFSHA256 && a.SuiteHash == b.SuiteHash
}

// readArtifact reads a missing file as an empty artifact.
func readArtifact(path string) (*artifact, error) {
	result := &artifact{Tests: map[string]*ereserver.CostEstimation{}, Failures: map[string]string{}}

	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return result, nil
	}

	if err != nil {
		return nil, err
	}

	if err := json.Unmarshal(data, result); err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}

	return result, nil
}

func writeArtifact(path string, result *artifact) error {
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding %s: %w", path, err)
	}

	return writeFile(path, append(data, '\n'))
}

// writeFile renames a complete temporary file over path, so an interrupted write keeps the last complete file.
func writeFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}

	temp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*")
	if err != nil {
		return err
	}

	_, err = temp.Write(data)
	// CreateTemp makes a private file, while the results are published.
	err = errors.Join(err, temp.Close(), os.Chmod(temp.Name(), 0o644))
	if err == nil {
		err = os.Rename(temp.Name(), path)
	}

	if err != nil {
		_ = os.Remove(temp.Name())
	}

	return err
}

func (k Kind) scan(resultsDir string, visit func(id string, other *artifact)) error {
	entries, err := os.ReadDir(k.dir(resultsDir, ""))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	if err != nil {
		return err
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		other, err := readArtifact(k.artifactPath(resultsDir, entry.Name()))
		if err != nil {
			return err
		}

		visit(entry.Name(), other)
	}

	return nil
}

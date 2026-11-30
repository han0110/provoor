package serve

import (
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

// chunkedWriter writes in small pieces and yields between them, so two writers without a common lock interleave.
type chunkedWriter struct{ buffer syncBuffer }

func (w *chunkedWriter) Write(data []byte) (int, error) {
	for chunk := range slices.Chunk(data, 512) {
		_, _ = w.buffer.Write(chunk)

		runtime.Gosched()
	}

	return len(data), nil
}

// A block line is larger than an atomic pipe write, and benchmarkoor drops a block line with text inside it.
func TestOutputKeepsLinesWhole(t *testing.T) {
	writer := &chunkedWriter{}
	output := NewOutput(writer)
	logger := slog.New(slog.NewTextHandler(output, nil))
	block := "{" + strings.Repeat("x", 64<<10) + "}"

	var wg sync.WaitGroup

	for i := range 32 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			if i%2 == 0 {
				_, _ = output.Write([]byte(block + "\n"))
			} else {
				logger.Info("waiting for the proof in flight")
			}
		}()
	}

	wg.Wait()

	lines := strings.Split(strings.TrimSuffix(writer.buffer.String(), "\n"), "\n")
	if len(lines) != 32 {
		t.Fatalf("output has %d lines, want 32", len(lines))
	}

	for _, line := range lines {
		if line != block && !strings.HasSuffix(line, `msg="waiting for the proof in flight"`) {
			t.Fatalf("line of %d bytes is not a whole line", len(line))
		}
	}
}

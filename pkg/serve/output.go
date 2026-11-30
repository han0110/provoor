package serve

import (
	"io"
	"sync"
)

// Output is the one stream of serve. Benchmarkoor merges stdout and stderr and reads each line that starts
// with "{" as a block log, so Output keeps each write whole.
type Output struct {
	mu     sync.Mutex
	writer io.Writer
}

// NewOutput returns an Output that writes to writer.
func NewOutput(writer io.Writer) *Output {
	return &Output{writer: writer}
}

// Write writes data in one piece.
func (o *Output) Write(data []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.writer.Write(data)
}

package docker

import (
	"bytes"
	"io"
	"strings"
	"sync"
)

// Output writes whole lines to one writer from several goroutines, so the lines of two streams never mix.
type Output struct {
	mu sync.Mutex
	w  io.Writer
}

// PrefixWriter writes each complete line to its Output with a prefix. Flush writes the rest.
type PrefixWriter struct {
	out     *Output
	prefix  string
	pending []byte
}

// NewOutput returns an Output on w.
func NewOutput(w io.Writer) *Output {
	return &Output{w: w}
}

func (o *Output) writeLine(line string) {
	o.mu.Lock()
	defer o.mu.Unlock()

	_, _ = io.WriteString(o.w, line+"\n")
}

// Prefixed returns a PrefixWriter that writes each line as "[prefix] line".
func (o *Output) Prefixed(prefix string) *PrefixWriter {
	return &PrefixWriter{out: o, prefix: "[" + prefix + "] "}
}

// Write writes each complete line of data and keeps the rest for the next call.
func (p *PrefixWriter) Write(data []byte) (int, error) {
	p.pending = append(p.pending, data...)
	for {
		newline := bytes.IndexByte(p.pending, '\n')
		if newline < 0 {
			return len(data), nil
		}

		line := strings.TrimRight(string(p.pending[:newline]), "\r")
		p.pending = p.pending[newline+1:]
		p.out.writeLine(p.prefix + line)
	}
}

// Flush writes the rest of an unterminated line.
func (p *PrefixWriter) Flush() {
	if len(p.pending) > 0 {
		p.out.writeLine(p.prefix + string(p.pending))
		p.pending = nil
	}
}

package deploy

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"sync"
)

type Output struct {
	mu sync.Mutex
	w  io.Writer
}

type PrefixWriter struct {
	out     *Output
	prefix  string
	pending []byte
}

func NewOutput(w io.Writer) *Output {
	return &Output{w: w}
}

func (o *Output) Printf(format string, args ...any) {
	o.mu.Lock()
	defer o.mu.Unlock()
	fmt.Fprintf(o.w, format+"\n", args...)
}

func (o *Output) Prefixed(prefix string) *PrefixWriter {
	return &PrefixWriter{out: o, prefix: "[" + prefix + "] "}
}

func (p *PrefixWriter) Write(data []byte) (int, error) {
	p.pending = append(p.pending, data...)
	for {
		newline := bytes.IndexByte(p.pending, '\n')
		if newline < 0 {
			return len(data), nil
		}
		line := strings.TrimRight(string(p.pending[:newline]), "\r")
		p.pending = p.pending[newline+1:]
		p.out.Printf("%s%s", p.prefix, line)
	}
}

func (p *PrefixWriter) Flush() {
	if len(p.pending) > 0 {
		p.out.Printf("%s%s", p.prefix, string(p.pending))
		p.pending = nil
	}
}

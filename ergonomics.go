package pjson

import (
	"encoding/json"
	"io"
)

// Compile-time interface checks for standard Go streaming interfaces.
var (
	_ io.Writer       = (*Parser)(nil)
	_ io.StringWriter = (*Parser)(nil)
)

// Done reports whether a complete top-level JSON value has been parsed.
func (p *Parser) Done() bool {
	return p.state == stateDone
}

// Write implements io.Writer, allowing Parser to be used directly with
// io.Copy, io.TeeReader, and io.MultiWriter. If an error occurs midway through
// chunk, Write returns the number of bytes consumed before the error alongside
// the error, satisfying the io.Writer contract.
func (p *Parser) Write(chunk []byte) (int, error) {
	return p.feedRaw(chunk, nil)
}

// WriteString implements io.StringWriter without copying s to a []byte.
// If an error occurs midway through s, WriteString returns the number of bytes
// consumed before the error alongside the error.
func (p *Parser) WriteString(s string) (int, error) {
	if len(s) == 0 {
		return 0, nil
	}
	return p.feedRaw(stringToBytes(s), nil)
}

// FeedString is a zero-copy string convenience wrapper around Feed.
func (p *Parser) FeedString(s string) ([]Event, error) {
	if len(s) == 0 {
		p.events = p.events[:0]
		return p.events, nil
	}
	b := stringToBytes(s)
	return p.Feed(b)
}

// Unmarshal heals the current partial JSON state and decodes it into v using
// encoding/json. Returns nil without modifying v if no JSON root has started yet.
func (p *Parser) Unmarshal(v any) error {
	snap := p.CompleteJSON()
	if len(snap) == 0 {
		return nil
	}
	return json.Unmarshal(snap, v)
}

// Complete parses partial JSON bytes and returns valid, healed JSON.
func Complete(data []byte, opts ...Option) ([]byte, error) {
	p := newParser(len(data)+16, opts)
	if err := p.FeedRaw(data, nil); err != nil {
		return nil, err
	}
	return p.CompleteJSON(), nil
}

// Unmarshal heals partial JSON bytes and decodes them into v using encoding/json.
func Unmarshal(data []byte, v any, opts ...Option) error {
	snap, err := Complete(data, opts...)
	if err != nil {
		return err
	}
	if len(snap) == 0 {
		return nil
	}
	return json.Unmarshal(snap, v)
}

// Scanner provides a bufio.Scanner / openai-go style iterator over an io.Reader.
type Scanner struct {
	r      io.Reader
	p      *Parser
	buf    []byte
	queue  []Event
	qIdx   int
	cur    Event
	err    error
	closed bool
}

// NewScanner creates a streaming event Scanner reading from r.
func NewScanner(r io.Reader, opts ...Option) *Scanner {
	return &Scanner{
		r:   r,
		p:   New(opts...),
		buf: make([]byte, 4096),
	}
}

// Next advances to the next streaming Event, returning false on EOF or error.
func (s *Scanner) Next() bool {
	for {
		if s.qIdx < len(s.queue) {
			s.cur = s.queue[s.qIdx]
			s.qIdx++
			return true
		}
		if s.closed {
			return false
		}
		n, rerr := s.r.Read(s.buf)
		if n > 0 {
			evs, err := s.p.Feed(s.buf[:n])
			s.queue = append(s.queue[:0], evs...)
			s.qIdx = 0
			if err != nil {
				s.err = err
				s.closed = true
			}
		}
		if rerr != nil {
			if rerr != io.EOF && s.err == nil {
				s.err = rerr
			}
			s.closed = true
		}
		if s.qIdx < len(s.queue) {
			continue
		}
		if s.closed {
			return false
		}
	}
}

// Event returns the current Event produced by Next.
func (s *Scanner) Event() Event { return s.cur }

// Err returns the first non-EOF error encountered by the Scanner.
func (s *Scanner) Err() error { return s.err }

// CompleteJSON returns the healed JSON snapshot accumulated so far.
func (s *Scanner) CompleteJSON() []byte { return s.p.CompleteJSON() }

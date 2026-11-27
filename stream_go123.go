//go:build go1.23

package pjson

import (
	"io"
	"iter"
)

// Stream returns a Go 1.23 iterator yielding incremental Event deltas from r.
func Stream(r io.Reader, opts ...Option) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		p := New(opts...)
		buf := make([]byte, 4096)
		for {
			n, rerr := r.Read(buf)
			if n > 0 {
				evs, err := p.Feed(buf[:n])
				for _, ev := range evs {
					if !yield(ev, nil) {
						return
					}
				}
				if err != nil {
					yield(Event{}, err)
					return
				}
			}
			if rerr != nil {
				if rerr != io.EOF {
					yield(Event{}, rerr)
				}
				return
			}
		}
	}
}

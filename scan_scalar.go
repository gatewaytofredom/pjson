package pjson

import (
	"encoding/binary"
	"math/bits"
)

// scanStringScalar returns the index of the first byte in b that requires
// special handling in a JSON string: '"', '\\', control (< 0x20), or non-ASCII
// (>= 0x80). Returns len(b) if all bytes in b are plain ASCII string bytes.
func scanStringScalar(b []byte) int {
	const (
		lo8   = 0x0101010101010101
		hi8   = 0x8080808080808080
		quote = 0x2222222222222222
		slash = 0x5c5c5c5c5c5c5c5c
		ctl   = 0x2020202020202020
	)

	i := 0
	for i+8 <= len(b) {
		w := binary.LittleEndian.Uint64(b[i:])
		xq := w ^ quote
		xs := w ^ slash
		mask := (w & hi8) |
			((w - ctl) & ^w & hi8) |
			((xq - lo8) & ^xq & hi8) |
			((xs - lo8) & ^xs & hi8)
		if mask != 0 {
			return i + bits.TrailingZeros64(mask)>>3
		}
		i += 8
	}

	for ; i < len(b); i++ {
		c := b[i]
		if c-0x20 >= 0x60 || c == '"' || c == '\\' {
			return i
		}
	}
	return len(b)
}

// skipWSScalar returns the index of the first byte in b that is not JSON
// whitespace (' ', '\t', '\n', '\r'), or len(b) if all bytes are whitespace.
func skipWSScalar(b []byte) int {
	i := 0
	for i < len(b) {
		c := b[i]
		if c > ' ' {
			return i
		}
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			return i
		}
		i++
	}
	return len(b)
}

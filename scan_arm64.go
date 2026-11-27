//go:build arm64 && !purego

package pjson

import (
	"encoding/binary"
	"math/bits"
)

//go:noescape
func scanStringNEONAsm(b []byte) int

//go:noescape
func skipWSNEONAsm(b []byte) int

// scanStringFast returns the index of the first byte in b that is '"', '\\',
// < 0x20, or >= 0x80, or len(b) if none is found.
// Checks the first 8 bytes inline via SWAR so short JSON keys/tokens avoid
// assembly call overhead, then dispatches longer runs to 32B/iter NEON.
func scanStringFast(b []byte) int {
	if len(b) < 24 {
		return scanStringScalar(b)
	}
	const (
		lo8   = 0x0101010101010101
		hi8   = 0x8080808080808080
		quote = 0x2222222222222222
		slash = 0x5c5c5c5c5c5c5c5c
		ctl   = 0x2020202020202020
	)
	w := binary.LittleEndian.Uint64(b)
	xq := w ^ quote
	xs := w ^ slash
	mask := (w & hi8) |
		((w - ctl) & ^w & hi8) |
		((xq - lo8) & ^xq & hi8) |
		((xs - lo8) & ^xs & hi8)
	if mask != 0 {
		return bits.TrailingZeros64(mask) >> 3
	}
	return 8 + scanStringNEON(b[8:])
}

// scanStringNEON scans b using ARM64 NEON (32 bytes/iter + 16-byte tail)
// with a scalar fallback for the final < 16 bytes.
func scanStringNEON(b []byte) int {
	n := len(b)
	if n >= 16 {
		i := scanStringNEONAsm(b)
		if i < n&^15 {
			return i
		}
		if i == n {
			return n
		}
		return i + scanStringScalar(b[i:])
	}
	return scanStringScalar(b)
}

// skipWSFast returns the index of the first byte in b that is not JSON
// whitespace (' ', '\t', '\n', '\r'), or len(b) if all bytes are whitespace.
// Fast-paths non-whitespace and short 1-2 byte gaps inline before NEON.
func skipWSFast(b []byte) int {
	if len(b) == 0 || b[0] > ' ' {
		return 0
	}
	if len(b) >= 16 {
		// Most JSON whitespace gaps are 1 byte (e.g. ": " or ", "); check b[1]
		// inline before paying an assembly call.
		if b[0] == ' ' && b[1] > ' ' {
			return 1
		}
		return skipWSNEON(b)
	}
	return skipWSScalar(b)
}

// skipWSNEON skips JSON whitespace using ARM64 NEON (32 bytes/iter + 16-byte tail)
// with a scalar fallback for the final < 16 bytes.
func skipWSNEON(b []byte) int {
	n := len(b)
	if n >= 16 {
		i := skipWSNEONAsm(b)
		if i < n&^15 {
			return i
		}
		if i == n {
			return n
		}
		return i + skipWSScalar(b[i:])
	}
	return skipWSScalar(b)
}

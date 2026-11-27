//go:build amd64 && !purego

package pjson

var hasAVX2 = cpuHasAVX2()

//go:noescape
func cpuHasAVX2() bool

//go:noescape
func scanStringAVX2Asm(b []byte) int

//go:noescape
func scanStringSSE2Asm(b []byte) int

//go:noescape
func skipWSAVX2Asm(b []byte) int

//go:noescape
func skipWSSSE2Asm(b []byte) int

// scanStringFast returns the index of the first byte in b that is '"', '\\',
// < 0x20, or >= 0x80, or len(b) if none is found.
func scanStringFast(b []byte) int {
	if hasAVX2 && len(b) >= 32 {
		return scanStringAVX2(b)
	}
	if len(b) >= 16 {
		return scanStringSSE2(b)
	}
	return scanStringScalar(b)
}

// scanStringAVX2 scans b using AVX2 (32 bytes/iter) with SSE2/scalar tail.
// Caller must only invoke when hasAVX2 is true.
func scanStringAVX2(b []byte) int {
	n := len(b)
	if n >= 32 {
		i := scanStringAVX2Asm(b)
		if i < n&^31 {
			return i
		}
		if i == n {
			return n
		}
		if n-i >= 16 {
			j := scanStringSSE2Asm(b[i:])
			if j < (n-i)&^15 {
				return i + j
			}
			i += j
			if i == n {
				return n
			}
		}
		return i + scanStringScalar(b[i:])
	}
	return scanStringScalar(b)
}

// scanStringSSE2 scans b using SSE2 (16 bytes/iter) with scalar tail.
func scanStringSSE2(b []byte) int {
	n := len(b)
	if n >= 16 {
		i := scanStringSSE2Asm(b)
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
func skipWSFast(b []byte) int {
	if hasAVX2 && len(b) >= 32 {
		return skipWSAVX2(b)
	}
	if len(b) >= 16 {
		return skipWSSSE2(b)
	}
	return skipWSScalar(b)
}

// skipWSAVX2 skips JSON whitespace using AVX2 (32 bytes/iter) with SSE2/scalar tail.
// Caller must only invoke when hasAVX2 is true.
func skipWSAVX2(b []byte) int {
	n := len(b)
	if n >= 32 {
		i := skipWSAVX2Asm(b)
		if i < n&^31 {
			return i
		}
		if i == n {
			return n
		}
		if n-i >= 16 {
			j := skipWSSSE2Asm(b[i:])
			if j < (n-i)&^15 {
				return i + j
			}
			i += j
			if i == n {
				return n
			}
		}
		return i + skipWSScalar(b[i:])
	}
	return skipWSScalar(b)
}

// skipWSSSE2 skips JSON whitespace using SSE2 (16 bytes/iter) with scalar tail.
func skipWSSSE2(b []byte) int {
	n := len(b)
	if n >= 16 {
		i := skipWSSSE2Asm(b)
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

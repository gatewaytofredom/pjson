//go:build amd64 && !purego

package pjson

import "testing"

func checkScanStringEquiv(t *testing.T, buf []byte, context string) {
	t.Helper()
	want := scanStringScalar(buf)
	if got := scanStringSSE2(buf); got != want {
		t.Fatalf("%s: scanStringSSE2=%d, want %d (len=%d)", context, got, want, len(buf))
	}
	if hasAVX2 {
		if got := scanStringAVX2(buf); got != want {
			t.Fatalf("%s: scanStringAVX2=%d, want %d (len=%d)", context, got, want, len(buf))
		}
	}
	if got := scanStringFast(buf); got != want {
		t.Fatalf("%s: scanStringFast=%d, want %d (len=%d)", context, got, want, len(buf))
	}
}

func checkSkipWSEquiv(t *testing.T, buf []byte, context string) {
	t.Helper()
	want := skipWSScalar(buf)
	if got := skipWSSSE2(buf); got != want {
		t.Fatalf("%s: skipWSSSE2=%d, want %d (len=%d)", context, got, want, len(buf))
	}
	if hasAVX2 {
		if got := skipWSAVX2(buf); got != want {
			t.Fatalf("%s: skipWSAVX2=%d, want %d (len=%d)", context, got, want, len(buf))
		}
	}
	if got := skipWSFast(buf); got != want {
		t.Fatalf("%s: skipWSFast=%d, want %d (len=%d)", context, got, want, len(buf))
	}
}

func isSpecialStringByte(b byte) bool {
	return b < 0x20 || b == '"' || b == '\\' || b >= 0x80
}

func TestScanStringSIMDEquivalence(t *testing.T) {
	// Nil and empty slices.
	checkScanStringEquiv(t, nil, "nil")
	checkScanStringEquiv(t, []byte{}, "empty")

	// Collect all valid printable ASCII bytes (0x20..0x7F excluding '"' and '\\').
	safeASCII := make([]byte, 0, 94)
	for c := 0x20; c <= 0x7F; c++ {
		if !isSpecialStringByte(byte(c)) {
			safeASCII = append(safeASCII, byte(c))
		}
	}

	// 1. Lengths 0..130 across slice alignments/offsets 0..31.
	backing := make([]byte, 32+130)
	for i := range backing {
		backing[i] = safeASCII[i%len(safeASCII)]
	}
	probes := []byte{0x00, 0x1F, '"', '\\', 0x80, 0xFF}
	for off := 0; off <= 31; off++ {
		for length := 0; length <= 130; length++ {
			buf := backing[off : off+length]
			checkScanStringEquiv(t, buf, "align-pure")
			if length > 0 {
				positions := []int{0, length / 2, length - 1}
				for _, pos := range positions {
					orig := buf[pos]
					for _, sp := range probes {
						buf[pos] = sp
						checkScanStringEquiv(t, buf, "align-special")
					}
					buf[pos] = orig
				}
			}
		}
	}

	// 2. Every special byte (0x00..0x1F, '"', '\\', 0x80..0xFF) placed at every position 0..65.
	specialBytes := make([]byte, 0, 162)
	for b := 0; b <= 0xFF; b++ {
		if isSpecialStringByte(byte(b)) {
			specialBytes = append(specialBytes, byte(b))
		}
	}
	buf96 := make([]byte, 96)
	for i := range buf96 {
		buf96[i] = 'a'
	}
	for pos := 0; pos <= 65; pos++ {
		for _, sp := range specialBytes {
			buf96[pos] = sp
			checkScanStringEquiv(t, buf96, "special-pos-full")
			checkScanStringEquiv(t, buf96[:pos+1], "special-pos-exact")
		}
		buf96[pos] = 'a'
	}

	// 3. Boundary check: every non-special ASCII byte at every position 0..65 (no false stops).
	for pos := 0; pos <= 65; pos++ {
		for _, okByte := range safeASCII {
			buf96[pos] = okByte
			checkScanStringEquiv(t, buf96, "safe-ascii-pos")
		}
		buf96[pos] = 'a'
	}

	// 4. Pure ASCII runs of length 1..256 with no special bytes.
	pure := make([]byte, 256)
	for i := range pure {
		pure[i] = safeASCII[i%len(safeASCII)]
	}
	for length := 1; length <= 256; length++ {
		checkScanStringEquiv(t, pure[:length], "pure-ascii-run")
	}
}

func TestSkipWSSIMDEquivalence(t *testing.T) {
	// Nil and empty slices.
	checkSkipWSEquiv(t, nil, "nil")
	checkSkipWSEquiv(t, []byte{}, "empty")

	wsBytes := [4]byte{' ', '\t', '\n', '\r'}

	// 1. All lengths 0..130 across slice alignments/offsets 0..31 with mixed and uniform whitespace.
	backing := make([]byte, 32+130)
	for i := range backing {
		backing[i] = wsBytes[i%4]
	}
	for off := 0; off <= 31; off++ {
		for length := 0; length <= 130; length++ {
			checkSkipWSEquiv(t, backing[off:off+length], "align-mixed-ws")
		}
	}
	for _, ws := range wsBytes {
		for i := range backing {
			backing[i] = ws
		}
		for length := 0; length <= 130; length++ {
			checkSkipWSEquiv(t, backing[:length], "single-ws")
		}
	}

	// 2. Every non-whitespace byte placed at every position 0..65.
	buf96 := make([]byte, 96)
	for i := range buf96 {
		buf96[i] = wsBytes[i%4]
	}
	for pos := 0; pos <= 65; pos++ {
		orig := buf96[pos]
		for b := 0; b <= 0xFF; b++ {
			c := byte(b)
			if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				continue
			}
			buf96[pos] = c
			checkSkipWSEquiv(t, buf96, "nonws-pos-full")
			checkSkipWSEquiv(t, buf96[:pos+1], "nonws-pos-exact")
		}
		buf96[pos] = orig
	}
}

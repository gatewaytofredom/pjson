//go:build arm64 && !purego

package pjson

import "testing"

func checkScanStringEquivNEON(t *testing.T, buf []byte, context string) {
	t.Helper()
	want := scanStringScalar(buf)
	if got := scanStringNEON(buf); got != want {
		t.Fatalf("%s: scanStringNEON=%d, want %d (len=%d)", context, got, want, len(buf))
	}
	if got := scanStringFast(buf); got != want {
		t.Fatalf("%s: scanStringFast=%d, want %d (len=%d)", context, got, want, len(buf))
	}
}

func checkSkipWSEquivNEON(t *testing.T, buf []byte, context string) {
	t.Helper()
	want := skipWSScalar(buf)
	if got := skipWSNEON(buf); got != want {
		t.Fatalf("%s: skipWSNEON=%d, want %d (len=%d)", context, got, want, len(buf))
	}
	if got := skipWSFast(buf); got != want {
		t.Fatalf("%s: skipWSFast=%d, want %d (len=%d)", context, got, want, len(buf))
	}
}

func isSpecialStringByteNEON(b byte) bool {
	return b < 0x20 || b == '"' || b == '\\' || b >= 0x80
}

func TestScanStringNEONEquivalence(t *testing.T) {
	checkScanStringEquivNEON(t, nil, "nil")
	checkScanStringEquivNEON(t, []byte{}, "empty")

	safeASCII := make([]byte, 0, 94)
	for c := 0x20; c <= 0x7F; c++ {
		if !isSpecialStringByteNEON(byte(c)) {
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
			checkScanStringEquivNEON(t, buf, "align-pure")
			if length > 0 {
				positions := []int{0, length / 2, length - 1}
				for _, pos := range positions {
					orig := buf[pos]
					for _, sp := range probes {
						buf[pos] = sp
						checkScanStringEquivNEON(t, buf, "align-special")
					}
					buf[pos] = orig
				}
			}
		}
	}

	// 2. Every special byte (0x00..0x1F, '"', '\\', 0x80..0xFF) at every position 0..65.
	specialBytes := make([]byte, 0, 162)
	for b := 0; b <= 0xFF; b++ {
		if isSpecialStringByteNEON(byte(b)) {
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
			checkScanStringEquivNEON(t, buf96, "special-pos-full")
			checkScanStringEquivNEON(t, buf96[:pos+1], "special-pos-exact")
		}
		buf96[pos] = 'a'
	}

	// 3. Every safe ASCII byte at every position 0..65 (no false stops).
	for pos := 0; pos <= 65; pos++ {
		for _, okByte := range safeASCII {
			buf96[pos] = okByte
			checkScanStringEquivNEON(t, buf96, "safe-ascii-pos")
		}
		buf96[pos] = 'a'
	}

	// 4. Pure ASCII runs of length 1..256.
	pure := make([]byte, 256)
	for i := range pure {
		pure[i] = safeASCII[i%len(safeASCII)]
	}
	for length := 1; length <= 256; length++ {
		checkScanStringEquivNEON(t, pure[:length], "pure-ascii-run")
	}
}

func TestSkipWSNEONEquivalence(t *testing.T) {
	checkSkipWSEquivNEON(t, nil, "nil")
	checkSkipWSEquivNEON(t, []byte{}, "empty")

	wsBytes := [4]byte{' ', '\t', '\n', '\r'}

	backing := make([]byte, 32+130)
	for i := range backing {
		backing[i] = wsBytes[i%4]
	}
	for off := 0; off <= 31; off++ {
		for length := 0; length <= 130; length++ {
			checkSkipWSEquivNEON(t, backing[off:off+length], "align-mixed-ws")
		}
	}
	for _, ws := range wsBytes {
		for i := range backing {
			backing[i] = ws
		}
		for length := 0; length <= 130; length++ {
			checkSkipWSEquivNEON(t, backing[:length], "single-ws")
		}
	}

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
			checkSkipWSEquivNEON(t, buf96, "nonws-pos-full")
			checkSkipWSEquivNEON(t, buf96[:pos+1], "nonws-pos-exact")
		}
		buf96[pos] = orig
	}
}

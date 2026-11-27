package pjson

import (
	"testing"
)

var (
	benchSinkInt   int
	benchSinkBytes []byte
)

var simdBenchSizes = []struct {
	name string
	size int
}{
	{"64B", 64},
	{"1KB", 1024},
	{"16KB", 16 * 1024},
}

func makeBenchASCII(n int) []byte {
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = 'a' + byte(i%26)
	}
	return buf
}

func makeBenchWS(n int) []byte {
	ws := [4]byte{' ', '\t', '\n', '\r'}
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = ws[i&3]
	}
	return buf
}

func BenchmarkScanStringScalar(b *testing.B) {
	for _, tc := range simdBenchSizes {
		buf := makeBenchASCII(tc.size)
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(buf)))
			b.ResetTimer()
			var sum int
			for i := 0; i < b.N; i++ {
				sum += scanStringScalar(buf)
			}
			benchSinkInt = sum
		})
	}
}

func BenchmarkScanStringFast(b *testing.B) {
	for _, tc := range simdBenchSizes {
		buf := makeBenchASCII(tc.size)
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(buf)))
			b.ResetTimer()
			var sum int
			for i := 0; i < b.N; i++ {
				sum += scanStringFast(buf)
			}
			benchSinkInt = sum
		})
	}
}

func BenchmarkSkipWSScalar(b *testing.B) {
	for _, tc := range simdBenchSizes {
		buf := makeBenchWS(tc.size)
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(buf)))
			b.ResetTimer()
			var sum int
			for i := 0; i < b.N; i++ {
				sum += skipWSScalar(buf)
			}
			benchSinkInt = sum
		})
	}
}

func BenchmarkSkipWSFast(b *testing.B) {
	for _, tc := range simdBenchSizes {
		buf := makeBenchWS(tc.size)
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(buf)))
			b.ResetTimer()
			var sum int
			for i := 0; i < b.N; i++ {
				sum += skipWSFast(buf)
			}
			benchSinkInt = sum
		})
	}
}

var streamBenchChunks = []struct {
	name      string
	chunkSize int
}{
	{"4B", 4},
	{"64B", 64},
	{"4KB", 4096},
}

func BenchmarkStreamFeed(b *testing.B) {
	payload := buildLargePayload(200)
	for _, tc := range streamBenchChunks {
		b.Run(tc.name, func(b *testing.B) {
			p := New()
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			var count int
			for i := 0; i < b.N; i++ {
				p.Reset()
				for off := 0; off < len(payload); off += tc.chunkSize {
					end := minInt(off+tc.chunkSize, len(payload))
					evs, err := p.Feed(payload[off:end])
					if err != nil {
						b.Fatal(err)
					}
					count += len(evs)
				}
			}
			benchSinkInt = count
		})
	}
}

func BenchmarkStreamFeedFunc(b *testing.B) {
	payload := buildLargePayload(200)
	for _, tc := range streamBenchChunks {
		b.Run(tc.name, func(b *testing.B) {
			p := New()
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			var count int
			onEvent := func(ev Event) {
				count++
			}
			for i := 0; i < b.N; i++ {
				p.Reset()
				for off := 0; off < len(payload); off += tc.chunkSize {
					end := minInt(off+tc.chunkSize, len(payload))
					if err := p.FeedFunc(payload[off:end], onEvent); err != nil {
						b.Fatal(err)
					}
				}
			}
			benchSinkInt = count
		})
	}
}

func BenchmarkCompleteJSON(b *testing.B) {
	payload := buildLargePayload(80)
	partial := payload[:len(payload)*3/4]
	p := New()
	if _, err := p.Feed(partial); err != nil {
		b.Fatal(err)
	}
	snapLen := len(p.CompleteJSON())
	b.ReportAllocs()
	b.SetBytes(int64(snapLen))
	b.ResetTimer()
	var out []byte
	for i := 0; i < b.N; i++ {
		out = p.CompleteJSON()
	}
	benchSinkBytes = out
}

func BenchmarkCompleteJSONAppendReuse(b *testing.B) {
	payload := buildLargePayload(80)
	partial := payload[:len(payload)*3/4]
	p := New()
	if _, err := p.Feed(partial); err != nil {
		b.Fatal(err)
	}
	snapLen := len(p.CompleteJSON())
	buf := make([]byte, 0, snapLen+64)
	b.ReportAllocs()
	b.SetBytes(int64(snapLen))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = p.CompleteJSONAppend(buf[:0])
	}
	benchSinkBytes = buf
}

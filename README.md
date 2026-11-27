# pjson

Zero-dependency, pure-Go (zero CGO) **$O(N)$ streaming partial JSON parser and path-delta engine** for LLM structured outputs, SSE proxies, and AI gateways.

Standard `encoding/json` rejects incomplete payloads until the closing `}` arrives, and naive heal-and-reparse loops re-scan from byte 0 on every token ($O(N^2)$). `pjson` advances a resumable byte-level state machine in **$O(N)$** time, using Plan 9 SIMD assembly on **amd64 (AVX2/SSE2)** and **arm64 (NEON)** with a portable SWAR (`uint64`) fallback on other architectures.

## Install

Requires Go 1.18+ (`Stream` requires Go 1.23+; `Scanner` and all other APIs work on Go 1.18+).

```bash
go get github.com/gatewaytofredom/pjson
```

Use `-tags purego` to disable amd64/arm64 assembly and force the pure-Go SWAR scanner (e.g. for restricted sandboxes or auditability).

## Performance

Verified on real hardware (`0 B/op`, `0 allocs/op` on `FeedRaw` after warmup):

| Benchmark | Intel i5-12400 (`amd64` AVX2) | Apple M4 (`arm64` NEON) |
| :--- | ---: | ---: |
| `StreamFeedRaw` (64 KB chunks) | **1.10 GB/s** (0 allocs) | **1.47 GB/s** (0 allocs) |
| `StreamFeedRaw` (64 B chunks) | **788 MB/s** (0 allocs) | **1.02 GB/s** (0 allocs) |
| `ScanStringFast` (16 KB) | **57.2 GB/s** | **26.4 GB/s** (3.1× vs SWAR) |
| `SkipWSFast` (16 KB) | **74.5 GB/s** | **45.6 GB/s** (26.2× vs scalar) |

## Quick Start

### Zero-allocation event streaming (`FeedRaw`)

Use `FeedRaw` with `WithDisableSnapshot()` on high-throughput proxies when you only need incremental path-delta events and want 0 B/op, 0 allocs/op after warmup. `ev.Path` and `ev.Value` borrow internal parser buffers and are valid only for the duration of the callback.

```go
p := pjson.New(pjson.WithDisableSnapshot())

for chunk := range sseStream {
	err := p.FeedRaw(chunk, func(ev pjson.RawEvent) {
		// ev.Kind: EventObjectStart, EventObjectEnd, EventArrayStart, EventArrayEnd,
		//          EventStringDelta, EventStringEnd, EventNumber, EventBool, EventNull
		// ev.Path: []byte (e.g. "items[0].summary") — copy if retained past callback
		// ev.Value: []byte (decoded UTF-8 delta or scalar literal)
	})
	if err != nil {
		return err
	}
}
```

### Convenience streaming, markdown fences, and trailing commas (`Feed`)

```go
p := pjson.New(
	pjson.WithMarkdownFence(),  // skip leading prose and ```json fences
	pjson.WithTrailingCommas(), // accept {"a":1,} and [1,2,]
)

for chunk := range sseStream {
	events, err := p.Feed(chunk)
	if err != nil {
		return err
	}
	for _, ev := range events {
		// ev.Path (string), ev.Value (string)
	}
}
```

### Partial JSON snapshots (`CompleteJSONAppend`)

Reuse a caller-owned slice to materialize valid, closed JSON at any byte boundary mid-stream:

```go
var snapshot []byte

for chunk := range sseStream {
	if _, err := p.Feed(chunk); err != nil {
		return err
	}
	snapshot = p.CompleteJSONAppend(snapshot[:0])
	// snapshot is valid JSON with incomplete trailing keys/literals trimmed
	// and open strings, arrays, and objects closed.
}
```

`p.CompleteJSON()` is a convenience wrapper around `p.CompleteJSONAppend(nil)`.

## Tests & Benchmarks

```bash
go test -race -v ./...
go test -tags purego ./...
go test -bench . -benchmem ./...
go test -bench=BenchmarkStreamFeedRaw -benchmem ./...
go test -fuzz=FuzzFeedFuncEquivalence -fuzztime=15s ./...
```

## License

[MIT](LICENSE)

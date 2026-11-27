# pjson

Zero-dependency, pure-Go **$O(N)$ incremental streaming partial JSON parser & path-delta engine** built for LLM structured outputs, SSE proxies, and AI gateways.

## Why
Standard `encoding/json` fails until the final `}` arrives. Naive "heal and re-parse" helpers re-scan the entire buffer on every token ($O(N^2)$). `pjson` advances a resumable byte-level state machine in **$O(N)$** time and emits typed path-delta events as bytes arrive — with optional `CompleteJSON()` healing at any point in the stream.

## Quick Start

```go
p := pjson.New(pjson.WithMarkdownFence())

for chunk := range sseStream {
    events, err := p.Feed(chunk)
    if err != nil {
        // handle malformed input
    }
    for _, ev := range events {
        // ev.Kind: StringDelta, Number, Bool, Null, ObjectStart, ObjectEnd, ArrayStart, ArrayEnd
        // ev.Path: e.g. "items[0].summary"
        // ev.Value: incremental decoded text / value
    }
}

// Or get valid healed JSON at any point mid-stream:
validBytes := p.CompleteJSON()
```

## Run Tests & Benchmarks

```bash
go test -race -v ./...
go test -bench . -benchmem ./...
go test -fuzz=FuzzFeedEquivalence -fuzztime=15s ./...
```

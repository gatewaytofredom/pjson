/*
Package pjson implements a zero-dependency, pure-Go O(N) incremental streaming
partial JSON parser and path-delta engine.

# Architecture

Instead of re-parsing accumulated bytes from offset 0 on every incoming chunk
(O(N^2)), Parser maintains a resumable byte-level state machine:

  - Container stack ([]frame) tracks nested objects/arrays and rewinds a live
    byte-slice path buffer (e.g. "items[0].summary") with zero heap allocations.
  - On amd64 and arm64 (unless built with -tags purego), plain ASCII string
    runs and whitespace are scanned with Plan 9 SIMD assembly: AVX2 (32B/iter,
    gated at init by CPUID + XGETBV) or SSE2 (16B/iter) on amd64, and NEON
    (32B/iter with VTBL whitespace lookup) on arm64, falling back to 8-byte
    SWAR on short tails and other architectures (riscv64, wasm, etc.).
  - Supports Go 1.18+ (Stream requires Go 1.23+; Scanner and all core APIs
    work on Go 1.18+).
  - Optional snapshot tracking (enabled by default; disable via
    WithDisableSnapshot) records the last safe byte offset so CompleteJSON and
    CompleteJSONAppend produce valid healed JSON in O(depth) time.

# Lifetimes & Concurrency

  - A Parser instance is not safe for concurrent use; use one Parser per stream
    and call Reset() (or pool via sync.Pool) to reuse buffers across streams.
  - RawEvent.Path and RawEvent.Value passed to FeedRaw callbacks borrow internal
    or input chunk slices and are only valid for the duration of the callback;
    copy them if you need to retain them.
  - Event slices returned by Feed are reused on the next Feed call.
*/
package pjson

# AGENTS.md — `pjson` (Pure-Go $O(N)$ Streaming Partial JSON Engine)

## Mission
Build a tiny, zero-dependency, pure-Go (zero CGO) **incremental $O(N)$ streaming partial JSON parser & path-delta engine** designed for LLM structured-output streams, SSE proxies, and AI gateways.

## Hard Architectural Constraints
1. **Zero external dependencies, zero CGO:** Standard library only (`go.mod` stays dependency-free).
2. **True $O(N)$ streaming:** `Feed(chunk []byte)` advances a resumable byte-level state machine — NEVER re-parse previously consumed bytes from index 0.
3. **Zero-allocation / low-allocation hot path:** Reuse internal scratch/path buffers; benchmark allocations (`go test -bench . -benchmem`) on every hot-path change.
4. **LLM-stream edge-case correctness:** Must cleanly handle:
   - Arbitrary chunk boundaries (including 1-byte-at-a-time feeding!)
   - Split UTF-8 multi-byte sequences and split `\uXXXX` / UTF-16 surrogate pairs
   - Incomplete numbers (`-`, `12.`, `1e-`), incomplete booleans/null (`tru`, `fal`, `nul`), dangling keys, trailing commas
   - Optional leading prose / Markdown code-fence stripping (` ```json ... ``` `)
   - Hard depth limit (`MaxDepth`, default 64) to prevent stack/nesting DoS
5. **Differential & Fuzz Rigor:** Every feature must pass:
   - `go test -race ./...`
   - 1-byte-at-a-time equivalence tests against `encoding/json` on complete valid JSON
   - Native Go fuzzing (`go test -fuzz=Fuzz -fuzztime=10s`) with zero panics and zero divergence

## Git & Commit Standards (Modeled on CPython)
- **Commit messages:** Short, plain, imperative, **≤ 72 characters** on the subject line. No emoji, no AI-generated multi-section walls of text.
  - Format: `<area>: <concise imperative summary>` (e.g. `parser: handle split UTF-16 surrogate pairs across chunks`, `healer: strip leading markdown code fences`).
  - Body (optional, 1–3 plain sentences): explain *why* and any benchmark delta in plain prose.
- **PR descriptions:** 1–3 concise, factual sentences — no bloated `### Summary / ### Verification` boilerplate tables. Let the diff and tests speak for themselves. Link `* Issue: #N` at the bottom when applicable.
- **Branching:** Develop features/fixes on focused short branches (`feat/...`, `fix/...`, `perf/...`); keep each commit small, self-contained, and passing `go test -race ./...`.
- **Never force-push `main`** and never commit generated binaries or temporary benchmark files.

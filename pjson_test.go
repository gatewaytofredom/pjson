package pjson

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func TestByteByByteStreamingAndCompleteJSON(t *testing.T) {
	input := `{"title":"Hello \uD83D\uDE00 world","count":42,"ratio":-3.14e-2,"ok":true,"empty":null,"items":[{"name":"café","tags":["a","b"]}]}`

	p := New()
	var title strings.Builder
	var name strings.Builder
	gotCount := ""
	gotRatio := ""
	gotOK := ""
	gotNull := false

	// Feed 1 byte at a time — worst-case chunk fragmentation!
	for i := 0; i < len(input); i++ {
		evs, err := p.Feed([]byte(input[i : i+1]))
		if err != nil {
			t.Fatalf("byte %d (%q): unexpected error: %v", i, input[i], err)
		}
		for _, ev := range evs {
			switch {
			case ev.Kind == EventStringDelta && ev.Path == "title":
				title.WriteString(ev.Value)
			case ev.Kind == EventStringDelta && ev.Path == "items[0].name":
				name.WriteString(ev.Value)
			case ev.Kind == EventNumber && ev.Path == "count":
				gotCount = ev.Value
			case ev.Kind == EventNumber && ev.Path == "ratio":
				gotRatio = ev.Value
			case ev.Kind == EventBool && ev.Path == "ok":
				gotOK = ev.Value
			case ev.Kind == EventNull && ev.Path == "empty":
				gotNull = true
			}
		}

		// CompleteJSON() MUST be valid JSON at EVERY single byte offset!
		if snap := p.CompleteJSON(); len(snap) > 0 {
			if !json.Valid(snap) {
				t.Fatalf("byte %d: CompleteJSON() produced invalid JSON: %s", i, string(snap))
			}
		}
	}

	if title.String() != "Hello 😀 world" {
		t.Fatalf("title mismatch: got %q, want %q", title.String(), "Hello 😀 world")
	}
	if name.String() != "café" {
		t.Fatalf("name mismatch: got %q, want %q", name.String(), "café")
	}
	if gotCount != "42" || gotRatio != "-3.14e-2" || gotOK != "true" || !gotNull {
		t.Fatalf("scalar mismatch: count=%q ratio=%q ok=%q null=%v", gotCount, gotRatio, gotOK, gotNull)
	}

	// Final CompleteJSON must decode identically to encoding/json on original input
	var want, got any
	if err := json.Unmarshal([]byte(input), &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(p.CompleteJSON(), &got); err != nil {
		t.Fatalf("final CompleteJSON unmarshal failed: %v (%s)", err, string(p.CompleteJSON()))
	}
	wb, _ := json.Marshal(want)
	gb, _ := json.Marshal(got)
	if string(wb) != string(gb) {
		t.Fatalf("final JSON mismatch:\nwant=%s\ngot =%s", wb, gb)
	}
}

func TestMarkdownFenceStripping(t *testing.T) {
	raw := "Sure! Here is the JSON:\n```json\n{\"status\":\"ready\",\"n\":7}\n```\n"
	p := New(WithMarkdownFence())
	var status strings.Builder
	for i := 0; i < len(raw); i += 3 {
		end := minInt(i+3, len(raw))
		evs, err := p.Feed([]byte(raw[i:end]))
		if err != nil {
			t.Fatalf("unexpected error at %d: %v", i, err)
		}
		for _, ev := range evs {
			if ev.Kind == EventStringDelta && ev.Path == "status" {
				status.WriteString(ev.Value)
			}
		}
	}
	if status.String() != "ready" {
		t.Fatalf("got status %q, want ready", status.String())
	}
	if !json.Valid(p.CompleteJSON()) {
		t.Fatalf("invalid CompleteJSON: %s", string(p.CompleteJSON()))
	}
}

func TestMaxDepthProtection(t *testing.T) {
	p := New(WithMaxDepth(4))
	_, err := p.Feed([]byte("[[[[[]]]]]"))
	if err != ErrMaxDepth {
		t.Fatalf("got err=%v, want ErrMaxDepth", err)
	}
}

func TestResetReuse(t *testing.T) {
	p := New()
	if _, err := p.Feed([]byte(`{"a":"one"}`)); err != nil {
		t.Fatal(err)
	}
	p.Reset()
	evs, err := p.Feed([]byte(`{"b":"two"}`))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ev := range evs {
		if ev.Kind == EventStringDelta && ev.Path == "b" && ev.Value == "two" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected reused parser to emit b=two, got %+v", evs)
	}
}

func FuzzFeedAndComplete(f *testing.F) {
	f.Add([]byte(`{"a":1,"b":"hello\nworld","c":[true,false,null]}`), uint8(1))
	f.Add([]byte(`{"emoji":"\uD83D\uDE00","nested":{"x":-1.5e+2}}`), uint8(3))
	f.Add([]byte(`{"truncated":"incomplete`), uint8(2))
	f.Fuzz(func(t *testing.T, data []byte, step uint8) {
		if step == 0 {
			step = 1
		}
		p := New()
		for i := 0; i < len(data); i += int(step) {
			end := minInt(i+int(step), len(data))
			_, err := p.Feed(data[i:end])
			if err != nil {
				return
			}
			if snap := p.CompleteJSON(); len(snap) > 0 {
				if !json.Valid(snap) {
					t.Fatalf("invalid CompleteJSON %q for prefix %q", string(snap), string(data[:end]))
				}
			}
		}
	})
}

func buildLargePayload(items int) []byte {
	var b strings.Builder
	b.WriteString(`{"items":[`)
	for i := 0; i < items; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"id":%d,"title":"item number %d","summary":"streaming structured output token by token"}`, i, i)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

func BenchmarkFeed4ByteChunks_ON(b *testing.B) {
	payload := buildLargePayload(80) // ~7.5 KB
	p := New()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p.Reset()
		for off := 0; off < len(payload); off += 4 {
			end := minInt(off+4, len(payload))
			if _, err := p.Feed(payload[off:end]); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkNaiveReparse4ByteChunks_ON2(b *testing.B) {
	payload := buildLargePayload(80) // ~7.5 KB
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for off := 4; off <= len(payload); off += 4 {
			// Simulates naive O(N^2) re-scan from byte 0 on every 4-byte token
			_ = json.Valid(payload[:off])
		}
	}
}

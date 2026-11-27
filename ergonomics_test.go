package pjson

import (
	"io"
	"strings"
	"testing"
)

func TestErgonomicInterfaces(t *testing.T) {
	type Payload struct {
		Name  string   `json:"name"`
		Count int      `json:"count"`
		Tags  []string `json:"tags"`
	}

	// 1. io.Writer / io.StringWriter + live partial Unmarshal
	p := New(WithMarkdownFence(), WithTrailingCommas())
	if _, err := io.WriteString(p, "```json\n{\"name\":\"Ali"); err != nil {
		t.Fatal(err)
	}
	var partial Payload
	if err := p.Unmarshal(&partial); err != nil {
		t.Fatalf("partial Unmarshal failed: %v", err)
	}
	if partial.Name != "Ali" || p.Done() {
		t.Fatalf("unexpected partial state: %+v done=%v", partial, p.Done())
	}

	if _, err := p.Write([]byte(`ce","count":7,"tags":["go","simd",],}`)); err != nil {
		t.Fatal(err)
	}
	if !p.Done() {
		t.Fatal("expected Done() == true")
	}
	var final Payload
	if err := p.Unmarshal(&final); err != nil {
		t.Fatalf("final Unmarshal failed: %v", err)
	}
	if final.Name != "Alice" || final.Count != 7 || len(final.Tags) != 2 || final.Tags[1] != "simd" {
		t.Fatalf("unexpected final struct: %+v", final)
	}

	// 2. Package-level 1-liner Unmarshal
	var oneLine Payload
	if err := Unmarshal([]byte(`{"name":"Bob","count":3,"tags":["a"`), &oneLine); err != nil {
		t.Fatalf("Unmarshal 1-liner failed: %v", err)
	}
	if oneLine.Name != "Bob" || oneLine.Count != 3 || len(oneLine.Tags) != 1 || oneLine.Tags[0] != "a" {
		t.Fatalf("unexpected 1-liner struct: %+v", oneLine)
	}

	// 3. Go 1.23 iter.Seq2 Stream
	var nameBuf strings.Builder
	for ev, err := range Stream(strings.NewReader(`{"name":"Streamed","count":9}`)) {
		if err != nil {
			t.Fatalf("Stream error: %v", err)
		}
		if ev.Kind == EventStringDelta && ev.Path == "name" {
			nameBuf.WriteString(ev.Value)
		}
	}
	if nameBuf.String() != "Streamed" {
		t.Fatalf("Stream name mismatch: %q", nameBuf.String())
	}

	// 4. Scanner (.Next / .Event / .Err)
	sc := NewScanner(strings.NewReader(`{"name":"Scanned","count":11}`))
	var scanned strings.Builder
	for sc.Next() {
		ev := sc.Event()
		if ev.Kind == EventStringDelta && ev.Path == "name" {
			scanned.WriteString(ev.Value)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("Scanner error: %v", err)
	}
	if scanned.String() != "Scanned" {
		t.Fatalf("Scanner name mismatch: %q", scanned.String())
	}
}

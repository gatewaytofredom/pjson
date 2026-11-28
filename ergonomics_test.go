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

	// 3. Scanner (.Next / .Event / .Err)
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

func TestWritePartialConsumedOnError(t *testing.T) {
	cases := []struct {
		name    string
		input   string
		opts    []Option
		wantN   int
		wantErr error
	}{
		{
			name:    "invalid syntax mid-object",
			input:   `{"a":1, bad}`,
			wantN:   8, // `{"a":1, ` consumed before 'b'
			wantErr: ErrInvalidSyntax,
		},
		{
			name:    "invalid number single-chunk",
			input:   `{"n":1.e}`,
			wantN:   5, // `{"n":` consumed before invalid fast-path number `1.e`
			wantErr: ErrInvalidSyntax,
		},
		{
			name:    "invalid literal prefix",
			input:   `{"b":trux}`,
			wantN:   8, // `{"b":tru` consumed before invalid byte 'x'
			wantErr: ErrInvalidSyntax,
		},
		{
			name:    "invalid escape mid-string",
			input:   `{"s":"ok\q"}`,
			wantN:   9, // `{"s":"ok\` consumed before 'q'
			wantErr: ErrInvalidSyntax,
		},
		{
			name:    "max depth exceeded mid-chunk",
			input:   `[[[1]]]`,
			opts:    []Option{WithMaxDepth(2)},
			wantN:   2, // `[[` consumed before 3rd '['
			wantErr: ErrMaxDepth,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name+"/Write", func(t *testing.T) {
			p := New(tc.opts...)
			n, err := p.Write([]byte(tc.input))
			if err != tc.wantErr {
				t.Fatalf("Write(%q) err = %v, want %v", tc.input, err, tc.wantErr)
			}
			if n != tc.wantN {
				t.Fatalf("Write(%q) n = %d, want %d", tc.input, n, tc.wantN)
			}
		})
		t.Run(tc.name+"/WriteString", func(t *testing.T) {
			p := New(tc.opts...)
			n, err := p.WriteString(tc.input)
			if err != tc.wantErr {
				t.Fatalf("WriteString(%q) err = %v, want %v", tc.input, err, tc.wantErr)
			}
			if n != tc.wantN {
				t.Fatalf("WriteString(%q) n = %d, want %d", tc.input, n, tc.wantN)
			}
		})
	}

	// Trailing bytes after complete root must still return (len(chunk), nil)
	// so io.Copy does not fail with io.ErrShortWrite.
	p := New()
	input := `{"ok":true} trailing text`
	n, err := io.Copy(p, strings.NewReader(input))
	if err != nil {
		t.Fatalf("io.Copy unexpected err: %v", err)
	}
	if int(n) != len(input) {
		t.Fatalf("io.Copy wrote %d bytes, want %d", n, len(input))
	}
}

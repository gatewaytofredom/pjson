package pjson_test

import (
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"strings"
	"testing"

	"github.com/gatewaytofredom/pjson"
)

// TestEcosystemGoAI covers the streaming structured-output expectations of
// zendev-sh/goai: markdown fences, high nesting depth, randomized chunk splits,
// io.Writer partial-consumption error contract, io.Copy on stateDone, and
// non-corrupted snapshots after syntax errors.
func TestEcosystemGoAI(t *testing.T) {
	t.Run("markdown fence with prose and random chunk splits", func(t *testing.T) {
		payload := "Here is the JSON you asked for:\n```json\n" +
			`{"user":{"name":"Alice","roles":["admin","dev"]},"score":99.5,"ok":true,"note":"line1\nline2"}` +
			"\n```\nHope this helps!"

		rng := rand.New(rand.NewSource(42))
		for trial := 0; trial < 20; trial++ {
			p := pjson.New(pjson.WithMarkdownFence(), pjson.WithMaxDepth(512))
			for pos := 0; pos < len(payload); {
				step := 1 + rng.Intn(7)
				if pos+step > len(payload) {
					step = len(payload) - pos
				}
				if _, err := p.WriteString(payload[pos : pos+step]); err != nil {
					t.Fatalf("trial %d pos %d: unexpected error: %v", trial, pos, err)
				}
				if snap := p.CompleteJSON(); len(snap) > 0 && !json.Valid(snap) {
					t.Fatalf("trial %d pos %d: invalid snapshot %q", trial, pos, string(snap))
				}
				pos += step
			}
			if !p.Done() {
				t.Fatalf("trial %d: expected Done()=true", trial)
			}
			var got map[string]any
			if err := p.Unmarshal(&got); err != nil {
				t.Fatalf("trial %d: Unmarshal failed: %v", trial, err)
			}
			if got["ok"] != true {
				t.Fatalf("trial %d: expected ok=true, got %#v", trial, got["ok"])
			}
		}
	})

	t.Run("io.Writer partial consumed count on invalid escape and clean snapshot", func(t *testing.T) {
		p := pjson.New(pjson.WithMaxDepth(512))
		chunk := `{"a":"ok\zbad"}`
		n, err := p.WriteString(chunk)
		if !errors.Is(err, pjson.ErrInvalidSyntax) {
			t.Fatalf("expected ErrInvalidSyntax, got %v", err)
		}
		if n <= 0 || n >= len(chunk) {
			t.Fatalf("expected partial byte count in (0, %d), got %d", len(chunk), n)
		}
		snap := p.CompleteJSON()
		if !json.Valid(snap) {
			t.Fatalf("snapshot corrupted after invalid escape: %q", string(snap))
		}
		if string(snap) != `{"a":"ok"}` {
			t.Fatalf("expected clean snapshot {\"a\":\"ok\"}, got %q", string(snap))
		}
	})

	t.Run("io.Copy with trailing prose after complete root does not ErrShortWrite", func(t *testing.T) {
		p := pjson.New(pjson.WithMarkdownFence())
		src := strings.NewReader("```json\n{\"k\":1}\n```\nextra trailing text")
		n, err := io.Copy(p, src)
		if err != nil {
			t.Fatalf("io.Copy failed: %v", err)
		}
		if n != int64(len("```json\n{\"k\":1}\n```\nextra trailing text")) {
			t.Fatalf("unexpected bytes copied: %d", n)
		}
		if string(p.CompleteJSON()) != `{"k":1}` {
			t.Fatalf("unexpected snapshot: %q", string(p.CompleteJSON()))
		}
	})
}

// TestEcosystemGrafanaAISDK covers grafana/ai-sdk expectations: Vercel fixJson
// partial-literal parity, CompleteJSON after Done() with trailing bytes,
// mid-stream resume across parsers, and valid JSON at every byte boundary.
func TestEcosystemGrafanaAISDK(t *testing.T) {
	t.Run("partial literals and trailing bytes after Done", func(t *testing.T) {
		cases := []struct {
			in   string
			want string
		}{
			{`{"a":t`, `{"a":true}`},
			{`{"a":tr`, `{"a":true}`},
			{`{"a":f`, `{"a":false}`},
			{`{"a":fals`, `{"a":false}`},
			{`{"a":n`, `{"a":null}`},
			{`{"a":nul`, `{"a":null}`},
			{`{"a":1} trailing`, `{"a":1}`},
		}
		for _, tc := range cases {
			got, err := pjson.Complete([]byte(tc.in), pjson.WithMaxDepth(512), pjson.WithCompleteLiterals())
			if err != nil {
				t.Fatalf("Complete(%q): %v", tc.in, err)
			}
			if string(got) != tc.want {
				t.Fatalf("Complete(%q) = %q, want %q", tc.in, string(got), tc.want)
			}
		}
	})

	t.Run("resume partial tool call across fresh parser", func(t *testing.T) {
		prefix := `{"query":"rate(http_requests_total[5m])","limit":10,"desc":"hello `
		rest := `world\nnext","active":true}`

		p1 := pjson.New(pjson.WithMaxDepth(512), pjson.WithCompleteLiterals())
		if _, err := p1.WriteString(prefix); err != nil {
			t.Fatal(err)
		}
		if !json.Valid(p1.CompleteJSON()) {
			t.Fatalf("invalid prefix snapshot: %q", string(p1.CompleteJSON()))
		}

		// Simulate resume: new parser fed prefix then remaining deltas.
		p2 := pjson.New(pjson.WithMaxDepth(512), pjson.WithCompleteLiterals())
		if _, err := p2.WriteString(prefix); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(rest); i++ {
			if _, err := p2.WriteString(rest[i : i+1]); err != nil {
				t.Fatalf("byte %d: %v", i, err)
			}
			snap := p2.CompleteJSON()
			if !json.Valid(snap) {
				t.Fatalf("byte %d: invalid snapshot %q", i, string(snap))
			}
		}
		if !p2.Done() {
			t.Fatal("expected Done()=true after resumed stream completes")
		}
	})
}

// TestEcosystemCharmFantasy covers charmbracelet/fantasy expectations:
// combined WithMarkdownFence + WithCompleteLiterals + WithTrailingCommas,
// CompleteJSONAppend buffer reuse without aliasing previous snapshots, and
// clean ErrInvalidSyntax on non-JSON syntax so callers can fall back to
// jsonrepair.
func TestEcosystemCharmFantasy(t *testing.T) {
	t.Run("fence + trailing commas + CompleteJSONAppend reuse", func(t *testing.T) {
		chunks := []string{
			"```json\n",
			`{"title":"LoTR",`,
			`"genres":["fantasy","adventure",],`,
			`"ok":tr`,
			`ue,}`,
			"\n```",
		}
		p := pjson.New(
			pjson.WithMarkdownFence(),
			pjson.WithCompleteLiterals(),
			pjson.WithTrailingCommas(),
		)
		var buf []byte
		var saved [][]byte
		for _, ch := range chunks {
			if _, err := p.WriteString(ch); err != nil {
				t.Fatalf("WriteString(%q): %v", ch, err)
			}
			buf = p.CompleteJSONAppend(buf[:0])
			if len(buf) > 0 {
				if !json.Valid(buf) {
					t.Fatalf("invalid snapshot %q after %q", string(buf), ch)
				}
				saved = append(saved, append([]byte(nil), buf...))
			}
		}
		if len(saved) == 0 || !p.Done() {
			t.Fatalf("expected non-empty snapshots and Done()=true")
		}
		var m map[string]any
		if err := json.Unmarshal(saved[len(saved)-1], &m); err != nil {
			t.Fatal(err)
		}
		if m["title"] != "LoTR" || m["ok"] != true {
			t.Fatalf("unexpected decoded map: %#v", m)
		}
	})

	t.Run("non-standard malformed JSON returns ErrInvalidSyntax for fallback", func(t *testing.T) {
		for _, bad := range []string{
			`{'name': 'Alice'}`,
			`{name: "Alice"}`,
			`{"a": 1 /* comment */}`,
		} {
			p := pjson.New(
				pjson.WithMarkdownFence(),
				pjson.WithCompleteLiterals(),
				pjson.WithTrailingCommas(),
			)
			if _, err := p.WriteString(bad); !errors.Is(err, pjson.ErrInvalidSyntax) {
				t.Fatalf("input %q: expected ErrInvalidSyntax, got %v", bad, err)
			}
		}
	})
}

// TestEcosystem9RouterTruncatedToolCalls covers truncation edge cases common
// in max_tokens-cut tool calls (bash scripts, escapes, unicode, numbers, keys).
func TestEcosystem9RouterTruncatedToolCalls(t *testing.T) {
	cases := []struct {
		name     string
		in       string
		wantJSON string
	}{
		{
			name:     "escaped bash script with trailing backslash",
			in:       `{"command":"echo \"hello\\`,
			wantJSON: `{"command":"echo \"hello\\"}`,
		},
		{
			name:     "truncated object key",
			in:       `{"command":"ls","desc`,
			wantJSON: `{"command":"ls"}`,
		},
		{
			name:     "truncated number decimal",
			in:       `{"command":"ls","timeout":1.`,
			wantJSON: `{"command":"ls","timeout":1}`,
		},
		{
			name:     "truncated exponent",
			in:       `{"n":1e`,
			wantJSON: `{"n":1}`,
		},
		{
			name:     "truncated unicode escape",
			in:       `{"command":"echo \u00`,
			wantJSON: `{"command":"echo "}`,
		},
		{
			name:     "string ending with colon",
			in:       `{"msg":"hello:`,
			wantJSON: `{"msg":"hello:"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := pjson.Complete([]byte(tc.in), pjson.WithMaxDepth(512), pjson.WithCompleteLiterals())
			if err != nil {
				t.Fatalf("Complete(%q): %v", tc.in, err)
			}
			if !json.Valid(got) {
				t.Fatalf("Complete(%q) returned invalid JSON: %q", tc.in, string(got))
			}
			if string(got) != tc.wantJSON {
				t.Fatalf("Complete(%q) = %q, want %q", tc.in, string(got), tc.wantJSON)
			}
		})
	}
}

func BenchmarkCompleteOneShot(b *testing.B) {
	for _, tc := range []struct {
		name  string
		input []byte
	}{
		{
			name:  "1k_escaped",
			input: []byte(`{"command":"cat << 'EOF'\n` + strings.Repeat(`echo line of script output\n`, 40)),
		},
		{
			name:  "16k_escaped",
			input: []byte(`{"command":"cat << 'EOF'\n` + strings.Repeat(`echo line of script output\n`, 600)),
		},
		{
			name:  "64k_escaped",
			input: []byte(`{"command":"cat << 'EOF'\n` + strings.Repeat(`echo line of script output\n`, 2400)),
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.input)))
			for i := 0; i < b.N; i++ {
				out, err := pjson.Complete(tc.input, pjson.WithCompleteLiterals())
				if err != nil || len(out) == 0 {
					b.Fatalf("unexpected error: %v", err)
				}
			}
		})
	}
}

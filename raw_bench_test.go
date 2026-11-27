package pjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func buildRichZeroAllocPayload(repeat int) []byte {
	var b strings.Builder
	b.WriteString(`{"service":"pjson-bench","version":2,"ok":true,"disabled":false,"meta":null,"matrix":[[1,2,3],[4,5,6]],"items":[`)
	for i := 0; i < repeat; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"id":%d,"score":-3.14e-2,"active":true,"deleted":false,"note":null,"name":"item-%d \"quoted\"\nline2\t\uD83D\uDE00 café","tags":["alpha","beta","gamma"],"nested":{"depth":2,"flags":[true,false,null]}}`, i, i)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

func TestFeedRawZeroAlloc(t *testing.T) {
	payload := buildRichZeroAllocPayload(32) // > 4KB so 4B, 64B, and 4KB all exercise streaming chunks

	chunkSizes := []struct {
		name      string
		chunkSize int
	}{
		{"4B", 4},
		{"64B", 64},
		{"4KB", 4096},
	}

	p := New(WithDisableSnapshot())
	var sink int
	onEvent := func(ev RawEvent) {
		sink += int(ev.Kind) + len(ev.Path) + len(ev.Value)
	}

	// Warm up once across full-buffer and small-chunk boundaries so all reusable
	// internal parser buffers reach their high-water capacities before measuring.
	p.Reset()
	if err := p.FeedRaw(payload, onEvent); err != nil {
		t.Fatalf("warmup full FeedRaw error: %v", err)
	}
	p.Reset()
	for off := 0; off < len(payload); off += 4 {
		end := minInt(off+4, len(payload))
		if err := p.FeedRaw(payload[off:end], onEvent); err != nil {
			t.Fatalf("warmup 4B FeedRaw error at %d: %v", off, err)
		}
	}

	for _, tc := range chunkSizes {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, func() {
				p.Reset()
				for off := 0; off < len(payload); off += tc.chunkSize {
					end := minInt(off+tc.chunkSize, len(payload))
					if err := p.FeedRaw(payload[off:end], onEvent); err != nil {
						t.Fatalf("chunkSize=%s off=%d: FeedRaw error: %v", tc.name, off, err)
					}
				}
			})
			if allocs != 0 {
				t.Fatalf("chunkSize=%s: expected 0 allocs/run, got %v", tc.name, allocs)
			}
		})
	}
	benchSinkInt = sink
}

func TestFeedRawEquivalence(t *testing.T) {
	longASCII := strings.Repeat("abcdefghij0123456789", 11) // 220 bytes across SIMD lanes
	longKey := "k_" + strings.Repeat("keysegment", 7)       // 72 bytes

	payloads := []struct {
		name string
		data []byte
	}{
		{
			name: "rich_object",
			data: []byte(fmt.Sprintf(`{`+
				`"long":"%s",`+
				`"%s":"long_key_val",`+
				`"escapes":"quote:\" backslash:\\ slash:\/ ctrl:\b\f\n\r\t end",`+
				`"surrogates":"grin:\uD83D\uDE00 rocket:\uD83D\uDE80 bmp:\u00E9\u4E2D",`+
				`"utf8":"日本語テスト 中文 한국어 café naïve 🚀🎉🔥✨",`+
				`"numbers":[0,-0,42,-1234567890,3.141592653589793,-2.5e-10,1e+20,1E5],`+
				`"bools":[true,false],`+
				`"nothing":null,`+
				`"empty_obj":{},`+
				`"empty_arr":[],`+
				`"empty_str":"",`+
				`"nested":{"a":[{"b":"ok","c":false,"d":null,"e":-99.5}]}`+
				`}`, longASCII, longKey)),
		},
		{
			name: "top_level_array",
			data: []byte(fmt.Sprintf(
				`[{},[],null,true,false,-42.5,"%s","emoji:\uD83D\uDE00 日本語 🚀",{"k":"a\"b\\c\nd"}]`,
				longASCII,
			)),
		},
	}

	chunkSizes := []int{1, 4, 16, 32, 64, 4096}

	for _, tc := range payloads {
		t.Run(tc.name, func(t *testing.T) {
			var baseline []Event

			for _, cs := range chunkSizes {
				pFeed := New()
				pRaw := New()
				pRawNoSnap := New(WithDisableSnapshot())

				var feedEvents []Event
				var rawEvents []Event
				var rawNoSnapEvents []Event

				for off := 0; off < len(tc.data); off += cs {
					end := minInt(off+cs, len(tc.data))
					chunk := tc.data[off:end]

					evs, err := pFeed.Feed(chunk)
					if err != nil {
						t.Fatalf("cs=%d off=%d: Feed error: %v", cs, off, err)
					}
					feedEvents = append(feedEvents, evs...)

					if err := pRaw.FeedRaw(chunk, func(ev RawEvent) {
						rawEvents = append(rawEvents, Event{
							Kind:  ev.Kind,
							Path:  string(ev.Path),
							Value: string(ev.Value),
						})
					}); err != nil {
						t.Fatalf("cs=%d off=%d: FeedRaw error: %v", cs, off, err)
					}

					if err := pRawNoSnap.FeedRaw(chunk, func(ev RawEvent) {
						rawNoSnapEvents = append(rawNoSnapEvents, Event{
							Kind:  ev.Kind,
							Path:  string(ev.Path),
							Value: string(ev.Value),
						})
					}); err != nil {
						t.Fatalf("cs=%d off=%d: FeedRaw(WithDisableSnapshot) error: %v", cs, off, err)
					}

					if !bytes.Equal(pFeed.CompleteJSON(), pRaw.CompleteJSON()) {
						t.Fatalf("cs=%d off=%d: CompleteJSON mismatch\nFeed:    %q\nFeedRaw: %q",
							cs, off, pFeed.CompleteJSON(), pRaw.CompleteJSON())
					}
				}

				gotFeed := coalesceEvents(feedEvents)
				gotRaw := coalesceEvents(rawEvents)
				gotRawNoSnap := coalesceEvents(rawNoSnapEvents)

				if !reflect.DeepEqual(gotRaw, gotFeed) {
					t.Fatalf("cs=%d: FeedRaw coalesced events != Feed\nwant: %+v\ngot:  %+v", cs, gotFeed, gotRaw)
				}
				if !reflect.DeepEqual(gotRawNoSnap, gotFeed) {
					t.Fatalf("cs=%d: FeedRaw(WithDisableSnapshot) coalesced events != Feed\nwant: %+v\ngot:  %+v", cs, gotFeed, gotRawNoSnap)
				}

				if baseline == nil {
					baseline = gotFeed
				} else if !reflect.DeepEqual(gotRaw, baseline) {
					t.Fatalf("cs=%d: coalesced events differ from cs=%d\nwant: %+v\ngot:  %+v", cs, chunkSizes[0], baseline, gotRaw)
				}
			}
		})
	}
}

func TestTrailingCommas(t *testing.T) {
	cases := []struct {
		name      string
		input     string
		cleanJSON string
		wantEvs   []Event
	}{
		{
			name:      "object_trailing_comma",
			input:     `{"a":1,}`,
			cleanJSON: `{"a":1}`,
			wantEvs: []Event{
				{Kind: EventObjectStart, Path: "", Value: ""},
				{Kind: EventNumber, Path: "a", Value: "1"},
				{Kind: EventObjectEnd, Path: "a", Value: ""},
			},
		},
		{
			name:      "array_trailing_comma",
			input:     `[1,2,]`,
			cleanJSON: `[1,2]`,
			wantEvs: []Event{
				{Kind: EventArrayStart, Path: "", Value: ""},
				{Kind: EventNumber, Path: "[0]", Value: "1"},
				{Kind: EventNumber, Path: "[1]", Value: "2"},
				{Kind: EventArrayEnd, Path: "[1]", Value: ""},
			},
		},
		{
			name:      "nested_trailing_commas",
			input:     `{"items":[{"x":1,},],}`,
			cleanJSON: `{"items":[{"x":1}]}`,
			wantEvs: []Event{
				{Kind: EventObjectStart, Path: "", Value: ""},
				{Kind: EventArrayStart, Path: "items", Value: ""},
				{Kind: EventObjectStart, Path: "items[0]", Value: ""},
				{Kind: EventNumber, Path: "items[0].x", Value: "1"},
				{Kind: EventObjectEnd, Path: "items[0].x", Value: ""},
				{Kind: EventArrayEnd, Path: "items[0]", Value: ""},
				{Kind: EventObjectEnd, Path: "items", Value: ""},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chunkSizes := []int{1, len(tc.input)}

			// 1. Enabled: must succeed, emit expected events, and heal to valid JSON.
			for _, cs := range chunkSizes {
				p := New(WithTrailingCommas())
				var gotEvs []Event

				for off := 0; off < len(tc.input); off += cs {
					end := minInt(off+cs, len(tc.input))
					evs, err := p.Feed([]byte(tc.input[off:end]))
					if err != nil {
						t.Fatalf("cs=%d off=%d: unexpected error with WithTrailingCommas: %v", cs, off, err)
					}
					gotEvs = append(gotEvs, evs...)
					if snap := p.CompleteJSON(); len(snap) > 0 && !json.Valid(snap) {
						t.Fatalf("cs=%d off=%d: CompleteJSON invalid: %s", cs, off, string(snap))
					}
				}

				gotCoalesced := coalesceEvents(gotEvs)
				if !reflect.DeepEqual(gotCoalesced, tc.wantEvs) {
					t.Fatalf("cs=%d: events mismatch\nwant: %+v\ngot:  %+v", cs, tc.wantEvs, gotCoalesced)
				}

				snap := p.CompleteJSON()
				if !json.Valid(snap) {
					t.Fatalf("cs=%d: final CompleteJSON invalid: %s", cs, string(snap))
				}
				assertJSONEqual(t, fmt.Sprintf("%s/cs=%d", tc.name, cs), snap, []byte(tc.cleanJSON))

				// Also verify FeedRaw with WithTrailingCommas matches.
				pRaw := New(WithTrailingCommas())
				var rawEvs []Event
				for off := 0; off < len(tc.input); off += cs {
					end := minInt(off+cs, len(tc.input))
					if err := pRaw.FeedRaw([]byte(tc.input[off:end]), func(ev RawEvent) {
						rawEvs = append(rawEvs, Event{
							Kind:  ev.Kind,
							Path:  string(ev.Path),
							Value: string(ev.Value),
						})
					}); err != nil {
						t.Fatalf("cs=%d off=%d: FeedRaw unexpected error with WithTrailingCommas: %v", cs, off, err)
					}
				}
				if gotRaw := coalesceEvents(rawEvs); !reflect.DeepEqual(gotRaw, tc.wantEvs) {
					t.Fatalf("cs=%d: FeedRaw events mismatch\nwant: %+v\ngot:  %+v", cs, tc.wantEvs, gotRaw)
				}
				if !json.Valid(pRaw.CompleteJSON()) {
					t.Fatalf("cs=%d: FeedRaw final CompleteJSON invalid: %s", cs, string(pRaw.CompleteJSON()))
				}
			}

			// 2. Disabled (default): trailing commas MUST still return ErrInvalidSyntax.
			for _, cs := range chunkSizes {
				p := New()
				var feedErr error
				for off := 0; off < len(tc.input); off += cs {
					end := minInt(off+cs, len(tc.input))
					if _, err := p.Feed([]byte(tc.input[off:end])); err != nil {
						feedErr = err
						break
					}
				}
				if !errors.Is(feedErr, ErrInvalidSyntax) {
					t.Fatalf("cs=%d: expected ErrInvalidSyntax when WithTrailingCommas disabled, got %v", cs, feedErr)
				}

				pRaw := New()
				var rawErr error
				for off := 0; off < len(tc.input); off += cs {
					end := minInt(off+cs, len(tc.input))
					if err := pRaw.FeedRaw([]byte(tc.input[off:end]), func(RawEvent) {}); err != nil {
						rawErr = err
						break
					}
				}
				if !errors.Is(rawErr, ErrInvalidSyntax) {
					t.Fatalf("cs=%d: FeedRaw expected ErrInvalidSyntax when WithTrailingCommas disabled, got %v", cs, rawErr)
				}
			}
		})
	}
}

func BenchmarkStreamFeedRaw(b *testing.B) {
	payload := buildLargePayload(1000) // ~94 KB so 64KB chunking spans multiple chunks
	chunks := []struct {
		name      string
		chunkSize int
	}{
		{"4B", 4},
		{"64B", 64},
		{"4KB", 4096},
		{"64KB", 65536},
	}

	for _, tc := range chunks {
		b.Run(tc.name, func(b *testing.B) {
			p := New(WithDisableSnapshot())
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			var count int
			onEvent := func(ev RawEvent) {
				count += int(ev.Kind) + len(ev.Path) + len(ev.Value)
			}
			for i := 0; i < b.N; i++ {
				p.Reset()
				for off := 0; off < len(payload); off += tc.chunkSize {
					end := minInt(off+tc.chunkSize, len(payload))
					if err := p.FeedRaw(payload[off:end], onEvent); err != nil {
						b.Fatal(err)
					}
				}
			}
			benchSinkInt = count
		})
	}
}

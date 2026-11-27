package pjson

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// coalesceEvents merges consecutive EventStringDelta events sharing the same Path
// so event streams produced at different chunk sizes can be compared for exact
// semantic equivalence.
func coalesceEvents(evs []Event) []Event {
	out := make([]Event, 0, len(evs))
	for _, ev := range evs {
		if ev.Kind == EventStringDelta && len(out) > 0 {
			prev := &out[len(out)-1]
			if prev.Kind == EventStringDelta && prev.Path == ev.Path {
				prev.Value += ev.Value
				continue
			}
		}
		out = append(out, ev)
	}
	return out
}

func assertJSONEqual(t *testing.T, label string, gotBytes, wantBytes []byte) {
	t.Helper()
	var got, want any
	if err := json.Unmarshal(wantBytes, &want); err != nil {
		t.Fatalf("%s: expected JSON invalid: %v", label, err)
	}
	if err := json.Unmarshal(gotBytes, &got); err != nil {
		t.Fatalf("%s: CompleteJSON unmarshal failed: %v\njson=%s", label, err, string(gotBytes))
	}
	if !reflect.DeepEqual(got, want) {
		gb, _ := json.Marshal(got)
		wb, _ := json.Marshal(want)
		t.Fatalf("%s: unmarshaled JSON mismatch\nwant: %s\ngot:  %s", label, wb, gb)
	}
}

func TestChunkSizeInvariance(t *testing.T) {
	longASCII := strings.Repeat("abcdefghij0123456789", 11) // 220 bytes (crosses 16/32/64/128/192)
	longKey := "k_" + strings.Repeat("keysegment", 7)       // 72 bytes (crosses 16/32/64)
	longWS := strings.Repeat(" \t\n\r", 19)                 // 76 bytes of mixed whitespace

	richJSON := fmt.Sprintf(`{`+
		`"long_ascii":"%s",`+
		`"%s":"value_for_long_key",`+
		`"escapes":"quote:\" backslash:\\ slash:\/ ctrl:\b\f\n\r\t end",`+
		`"surrogates":"grin:\uD83D\uDE00 rocket:\uD83D\uDE80 bmp:\u00E9\u4E2D",`+
		`"utf8":"日本語テスト café naïve 🚀🎉🔥✨ %s",`+
		`"numbers":[0,-0,42,-1234567890,3.141592653589793,-2.5e-10,1e+20,1E5],`+
		`"bools":[true,false],`+
		`"nothing":null,`+
		`"empty_obj":{},`+
		`"empty_arr":[],`+
		`"empty_str":"",`+
		`"ws_padded":%s{"a":%s1,%s"b":%s[true,%sfalse,%snull]},`+
		`"deep":{"l1":{"l2":{"l3":[{"l4":{"l5":[{"l6":{"l7":{"l8":{"leaf":"ok","n":99}}}}]}}]}}}`+
		`}`,
		longASCII, longKey, longASCII[:80],
		longWS, longWS, longWS, longWS, longWS, longWS,
	)

	// Payload containing raw unescaped control chars (\n, \t, \r, \x01) inside strings,
	// which pjson sanitizes into valid JSON escapes.
	rawCtrlInput := fmt.Sprintf(
		"{\"prefix\":\"%s\",\"raw_ctrl\":\"line1\nline2\ttab\rcr\x01soh\",\"tail\":\"%s\",\"ok\":true}",
		longASCII, longASCII[:90],
	)
	rawCtrlExpected := fmt.Sprintf(
		`{"prefix":"%s","raw_ctrl":"line1\nline2\ttab\rcr\u0001soh","tail":"%s","ok":true}`,
		longASCII, longASCII[:90],
	)

	topArrayJSON := fmt.Sprintf(
		`[{},[],null,true,false,-42.5,"%s","emoji:\uD83D\uDE00 日本語",{"nested":["a\"b","c\\d"]}]`,
		longASCII,
	)

	cases := []struct {
		name         string
		input        []byte
		expectedJSON []byte
	}{
		{
			name:         "rich_object",
			input:        []byte(richJSON),
			expectedJSON: []byte(richJSON),
		},
		{
			name:         "raw_control_chars",
			input:        []byte(rawCtrlInput),
			expectedJSON: []byte(rawCtrlExpected),
		},
		{
			name:         "top_level_array",
			input:        []byte(topArrayJSON),
			expectedJSON: []byte(topArrayJSON),
		},
	}

	baseChunkSizes := []int{1, 2, 3, 4, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 256}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chunkSizes := append(append([]int(nil), baseChunkSizes...), len(tc.input))
			var baselineEvents []Event

			for _, cs := range chunkSizes {
				pFeed := New()
				pFunc := New()

				var allFeedEvents []Event
				var allFuncEvents []Event
				appendBuf := make([]byte, 0, len(tc.input)+128)
				const sentinel = "PREFIX:"

				for off := 0; off < len(tc.input); off += cs {
					end := minInt(off+cs, len(tc.input))
					chunk := tc.input[off:end]

					evs, err := pFeed.Feed(chunk)
					if err != nil {
						t.Fatalf("chunkSize=%d offset=%d: Feed error: %v", cs, off, err)
					}
					chunkFeed := append([]Event(nil), evs...)

					var chunkFunc []Event
					err = pFunc.FeedFunc(chunk, func(ev Event) {
						chunkFunc = append(chunkFunc, ev)
					})
					if err != nil {
						t.Fatalf("chunkSize=%d offset=%d: FeedFunc error: %v", cs, off, err)
					}

					// Feed and FeedFunc MUST emit identical events for every chunk.
					if !reflect.DeepEqual(chunkFeed, chunkFunc) {
						t.Fatalf("chunkSize=%d offset=%d: Feed vs FeedFunc mismatch\nFeed:     %+v\nFeedFunc: %+v",
							cs, off, chunkFeed, chunkFunc)
					}

					allFeedEvents = append(allFeedEvents, chunkFeed...)
					allFuncEvents = append(allFuncEvents, chunkFunc...)

					// CompleteJSON and CompleteJSONAppend MUST match and produce valid JSON at every boundary.
					snapFeed := pFeed.CompleteJSON()
					snapFunc := pFunc.CompleteJSON()
					if !bytes.Equal(snapFeed, snapFunc) {
						t.Fatalf("chunkSize=%d offset=%d: CompleteJSON mismatch between Feed and FeedFunc\nFeed: %q\nFunc: %q",
							cs, off, snapFeed, snapFunc)
					}

					// Test CompleteJSONAppend with nil destination.
					snapAppendNil := pFunc.CompleteJSONAppend(nil)
					if !bytes.Equal(snapFeed, snapAppendNil) {
						t.Fatalf("chunkSize=%d offset=%d: CompleteJSONAppend(nil) mismatch\nCompleteJSON:       %q\nCompleteJSONAppend: %q",
							cs, off, snapFeed, snapAppendNil)
					}

					// Test CompleteJSONAppend with pre-populated destination buffer.
					appendBuf = append(appendBuf[:0], sentinel...)
					appendBuf = pFeed.CompleteJSONAppend(appendBuf)
					if !bytes.HasPrefix(appendBuf, []byte(sentinel)) {
						t.Fatalf("chunkSize=%d offset=%d: CompleteJSONAppend clobbered prefix: %q", cs, off, appendBuf)
					}
					if !bytes.Equal(appendBuf[len(sentinel):], snapFeed) {
						t.Fatalf("chunkSize=%d offset=%d: CompleteJSONAppend(prefixed) mismatch\nCompleteJSON:       %q\nCompleteJSONAppend: %q",
							cs, off, snapFeed, appendBuf[len(sentinel):])
					}

					if len(snapFeed) > 0 && !json.Valid(snapFeed) {
						t.Fatalf("chunkSize=%d offset=%d: CompleteJSON invalid JSON: %s", cs, off, string(snapFeed))
					}
				}

				normalized := coalesceEvents(allFeedEvents)
				if baselineEvents == nil {
					baselineEvents = normalized
				} else if !reflect.DeepEqual(normalized, baselineEvents) {
					t.Fatalf("chunkSize=%d: coalesced events differ from chunkSize=%d\nwant: %+v\ngot:  %+v",
						cs, chunkSizes[0], baselineEvents, normalized)
				}

				finalJSON := pFeed.CompleteJSON()
				assertJSONEqual(t, fmt.Sprintf("%s/chunkSize=%d", tc.name, cs), finalJSON, tc.expectedJSON)
			}
		})
	}
}

func TestSignedByteBoundaryStrings(t *testing.T) {
	// Target the classic SSE2/AVX2 signed-byte boundary bugs across every SIMD lane 0..63:
	// - 0x00, 0x0A, 0x1F: control chars (< 0x20), MUST stop string fast-scan
	// - 0x20: space (lowest valid unescaped ASCII), MUST NOT stop
	// - 0x22: '"' (quote), MUST stop
	// - 0x5C: '\' (backslash), MUST stop
	// - 0x7F: DEL (highest signed int8 positive byte, valid printable/unescaped JSON ASCII), MUST NOT stop
	// - 0x80: lowest negative int8 byte (non-ASCII UTF-8), fast & scalar MUST agree
	// - 0xC2, 0xE2, 0xF0, 0xFF: other high bytes, fast & scalar MUST agree
	t.Run("scanString_every_lane_0_to_63", func(t *testing.T) {
		type probe struct {
			b        byte
			name     string
			mustStop int // 1 = must stop at pos, -1 = must NOT stop (return full len), 0 = fast must match scalar
		}
		probes := []probe{
			{0x00, "NUL_0x00", 1},
			{0x01, "SOH_0x01", 1},
			{0x0A, "LF_0x0A", 1},
			{0x1E, "RS_0x1E", 1},
			{0x1F, "US_0x1F", 1},
			{0x20, "SPACE_0x20", -1},
			{0x21, "BANG_0x21", -1},
			{0x22, "QUOTE_0x22", 1},
			{0x23, "HASH_0x23", -1},
			{0x5B, "LBRACK_0x5B", -1},
			{0x5C, "BACKSLASH_0x5C", 1},
			{0x5D, "RBRACK_0x5D", -1},
			{0x7E, "TILDE_0x7E", -1},
			{0x7F, "DEL_0x7F", -1},
			{0x80, "HIGH_0x80", 0},
			{0x81, "HIGH_0x81", 0},
			{0xC2, "UTF8_2B_0xC2", 0},
			{0xE2, "UTF8_3B_0xE2", 0},
			{0xF0, "UTF8_4B_0xF0", 0},
			{0xFE, "HIGH_0xFE", 0},
			{0xFF, "HIGH_0xFF", 0},
		}

		// Test multiple tail lengths to hit 16/32/64-byte SIMD loops and scalar tails.
		extraLengths := []int{0, 1, 7, 15, 16, 31, 32, 64}

		for _, pr := range probes {
			for lane := 0; lane < 64; lane++ {
				for _, extra := range extraLengths {
					totalLen := lane + 1 + extra
					buf := bytes.Repeat([]byte{'a'}, totalLen)
					buf[lane] = pr.b

					gotScalar := scanStringScalar(buf)
					gotFast := scanStringFast(buf)

					if gotFast != gotScalar {
						t.Fatalf("probe=%s (0x%02X) lane=%d len=%d: scanStringFast=%d != scanStringScalar=%d",
							pr.name, pr.b, lane, totalLen, gotFast, gotScalar)
					}
					if pr.mustStop == 1 && gotFast != lane {
						t.Fatalf("probe=%s (0x%02X) lane=%d len=%d: expected stop at %d, got %d",
							pr.name, pr.b, lane, totalLen, lane, gotFast)
					}
					if pr.mustStop == -1 && gotFast != totalLen {
						t.Fatalf("probe=%s (0x%02X) lane=%d len=%d: expected full scan %d, got %d",
							pr.name, pr.b, lane, totalLen, totalLen, gotFast)
					}
				}
			}
		}
	})

	t.Run("skipWS_every_lane_0_to_63", func(t *testing.T) {
		nonWS := []byte{0x00, 0x08, 0x0B, 0x0C, 0x1F, 0x21, 0x22, 0x5C, 0x7F, 0x80, 0xA0, 0xFF, '{', '"', '0'}
		wsPattern := []byte{' ', '\t', '\n', '\r'}

		for _, stopByte := range nonWS {
			for lane := 0; lane < 64; lane++ {
				for _, extra := range []int{0, 1, 16, 32, 64} {
					totalLen := lane + 1 + extra
					buf := make([]byte, totalLen)
					for i := range buf {
						buf[i] = wsPattern[i%len(wsPattern)]
					}
					buf[lane] = stopByte

					gotScalar := skipWSScalar(buf)
					gotFast := skipWSFast(buf)

					if gotFast != gotScalar || gotFast != lane {
						t.Fatalf("stopByte=0x%02X lane=%d len=%d: skipWSFast=%d skipWSScalar=%d want=%d",
							stopByte, lane, totalLen, gotFast, gotScalar, lane)
					}
				}
			}
		}

		// All-whitespace buffers of lengths 0..130
		for n := 0; n <= 130; n++ {
			buf := make([]byte, n)
			for i := range buf {
				buf[i] = wsPattern[i%len(wsPattern)]
			}
			gotScalar := skipWSScalar(buf)
			gotFast := skipWSFast(buf)
			if gotFast != n || gotScalar != n {
				t.Fatalf("all-WS len=%d: skipWSFast=%d skipWSScalar=%d want=%d", n, gotFast, gotScalar, n)
			}
		}
	})

	// End-to-end Parser verification with boundary bytes placed at every lane 0..63
	// inside a JSON string value.
	t.Run("parser_end_to_end_every_lane_0_to_63", func(t *testing.T) {
		type e2eCase struct {
			name     string
			rawSeq   []byte // bytes placed inside JSON string
			wantRune string // expected decoded substring
		}
		e2eCases := []e2eCase{
			{name: "DEL_0x7F", rawSeq: []byte{0x7F}, wantRune: "\x7f"},
			{name: "UTF8_U0080", rawSeq: []byte{0xC2, 0x80}, wantRune: "\u0080"},
			{name: "CTRL_0x1F", rawSeq: []byte{0x1F}, wantRune: "\x1f"},
			{name: "SPACE_0x20", rawSeq: []byte{0x20}, wantRune: " "},
			{name: "ESC_QUOTE", rawSeq: []byte(`\"`), wantRune: `"`},
			{name: "ESC_BACKSLASH", rawSeq: []byte(`\\`), wantRune: `\`},
		}

		for _, ec := range e2eCases {
			for lane := 0; lane < 64; lane++ {
				prefix := strings.Repeat("x", lane)
				suffix := strings.Repeat("y", 64-lane)

				var payload bytes.Buffer
				payload.WriteString(`{"v":"`)
				payload.WriteString(prefix)
				payload.Write(ec.rawSeq)
				payload.WriteString(suffix)
				payload.WriteString(`"}`)

				wantVal := prefix + ec.wantRune + suffix

				// Verify both single-shot and 1-byte streaming with Feed and FeedFunc.
				for _, cs := range []int{payload.Len(), 1, 17} {
					pFeed := New()
					pFunc := New()
					var gotFeed, gotFunc strings.Builder
					data := payload.Bytes()

					for off := 0; off < len(data); off += cs {
						end := minInt(off+cs, len(data))
						chunk := data[off:end]

						evs, err := pFeed.Feed(chunk)
						if err != nil {
							t.Fatalf("%s lane=%d cs=%d: Feed error: %v", ec.name, lane, cs, err)
						}
						for _, ev := range evs {
							if ev.Kind == EventStringDelta && ev.Path == "v" {
								gotFeed.WriteString(ev.Value)
							}
						}

						err = pFunc.FeedFunc(chunk, func(ev Event) {
							if ev.Kind == EventStringDelta && ev.Path == "v" {
								gotFunc.WriteString(ev.Value)
							}
						})
						if err != nil {
							t.Fatalf("%s lane=%d cs=%d: FeedFunc error: %v", ec.name, lane, cs, err)
						}
					}

					if gotFeed.String() != wantVal {
						t.Fatalf("%s lane=%d cs=%d: Feed decoded %q, want %q", ec.name, lane, cs, gotFeed.String(), wantVal)
					}
					if gotFunc.String() != wantVal {
						t.Fatalf("%s lane=%d cs=%d: FeedFunc decoded %q, want %q", ec.name, lane, cs, gotFunc.String(), wantVal)
					}

					snap := pFeed.CompleteJSON()
					if !json.Valid(snap) {
						t.Fatalf("%s lane=%d cs=%d: CompleteJSON invalid: %q", ec.name, lane, cs, snap)
					}
					var decoded struct {
						V string `json:"v"`
					}
					if err := json.Unmarshal(snap, &decoded); err != nil {
						t.Fatalf("%s lane=%d cs=%d: unmarshal failed: %v", ec.name, lane, cs, err)
					}
					if decoded.V != wantVal {
						t.Fatalf("%s lane=%d cs=%d: CompleteJSON decoded %q, want %q", ec.name, lane, cs, decoded.V, wantVal)
					}
				}
			}
		}
	})
}

func FuzzFeedFuncEquivalence(f *testing.F) {
	f.Add([]byte(`{"a":1,"b":"hello world","c":[true,false,null]}`), uint8(1))
	f.Add([]byte(`{"long":"`+strings.Repeat("0123456789abcdef", 8)+`","esc":"\"\\\n\t\uD83D\uDE00"}`), uint8(7))
	f.Add([]byte(strings.Repeat(" \t\r\n", 20)+`{"k":"café 日本語 🚀"}`), uint8(16))
	f.Add([]byte("{\"b\":\"\x7f\xc2\x80\x1f\x20\"}"), uint8(3))
	f.Add([]byte(`{"truncated":"incomplete\uD83D`), uint8(2))
	f.Add([]byte{}, uint8(1))
	f.Add([]byte("\x00\x1f\x20\x22\x5c\x7f\x80\xff"), uint8(4))

	f.Fuzz(func(t *testing.T, data []byte, step uint8) {
		// 1. Direct SIMD vs scalar scanner equivalence on arbitrary fuzz bytes
		// (including unaligned offsets when len(data) > 1).
		if gotFast, gotScalar := scanStringFast(data), scanStringScalar(data); gotFast != gotScalar {
			t.Fatalf("scanStringFast(%x)=%d != scanStringScalar=%d", data, gotFast, gotScalar)
		}
		if gotFast, gotScalar := skipWSFast(data), skipWSScalar(data); gotFast != gotScalar {
			t.Fatalf("skipWSFast(%x)=%d != skipWSScalar=%d", data, gotFast, gotScalar)
		}
		if len(data) > 1 {
			sub := data[1:]
			if gotFast, gotScalar := scanStringFast(sub), scanStringScalar(sub); gotFast != gotScalar {
				t.Fatalf("unaligned scanStringFast(%x)=%d != scanStringScalar=%d", sub, gotFast, gotScalar)
			}
			if gotFast, gotScalar := skipWSFast(sub), skipWSScalar(sub); gotFast != gotScalar {
				t.Fatalf("unaligned skipWSFast(%x)=%d != skipWSScalar=%d", sub, gotFast, gotScalar)
			}
		}

		// 2. Feed vs FeedFunc event stream & CompleteJSON/CompleteJSONAppend equivalence.
		if step == 0 {
			step = 1
		}
		pFeed := New()
		pFunc := New()
		var appendBuf []byte

		for i := 0; i < len(data); i += int(step) {
			end := minInt(i+int(step), len(data))
			chunk := data[i:end]

			evs, errFeed := pFeed.Feed(chunk)
			feedCopy := append([]Event(nil), evs...)

			var funcEvs []Event
			errFunc := pFunc.FeedFunc(chunk, func(ev Event) {
				funcEvs = append(funcEvs, ev)
			})

			if (errFeed == nil) != (errFunc == nil) || (errFeed != nil && errFeed.Error() != errFunc.Error()) {
				t.Fatalf("step=%d off=%d: error mismatch Feed=%v FeedFunc=%v", step, i, errFeed, errFunc)
			}
			if !reflect.DeepEqual(feedCopy, funcEvs) {
				t.Fatalf("step=%d off=%d: events mismatch\nFeed:     %+v\nFeedFunc: %+v", step, i, feedCopy, funcEvs)
			}

			if errFeed != nil {
				return
			}

			snapFeed := pFeed.CompleteJSON()
			snapFunc := pFunc.CompleteJSON()
			if !bytes.Equal(snapFeed, snapFunc) {
				t.Fatalf("step=%d off=%d: CompleteJSON mismatch Feed=%q FeedFunc=%q", step, i, snapFeed, snapFunc)
			}

			appendBuf = pFunc.CompleteJSONAppend(appendBuf[:0])
			if !bytes.Equal(snapFeed, appendBuf) {
				t.Fatalf("step=%d off=%d: CompleteJSONAppend mismatch CompleteJSON=%q Append=%q", step, i, snapFeed, appendBuf)
			}

			if len(snapFeed) > 0 && !json.Valid(snapFeed) {
				t.Fatalf("step=%d off=%d: invalid CompleteJSON %q for prefix %x", step, i, string(snapFeed), data[:end])
			}
		}
	})
}

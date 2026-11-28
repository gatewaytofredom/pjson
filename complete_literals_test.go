package pjson

import (
	"encoding/json"
	"reflect"
	"testing"
)

// TestCompleteLiterals_VercelFixJSONParity verifies 100% parity with all 43
// Vercel AI SDK / grafana/ai-sdk fix_json_test.go cases when WithCompleteLiterals
// is enabled.
func TestCompleteLiterals_VercelFixJSONParity(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		// Empty
		{"empty", "", ""},
		// Literals
		{"nul", "nul", "null"},
		{"t", "t", "true"},
		{"fals", "fals", "false"},
		// Numbers
		{"incomplete decimal", "12.", "12"},
		{"number with dot", "12.2", "12.2"},
		{"negative", "-12", "-12"},
		{"incomplete negative", "-", ""},
		{"e-notation 2.5e", "2.5e", "2.5"},
		{"e-notation 2.5e-", "2.5e-", "2.5"},
		{"e-notation 2.5e3", "2.5e3", "2.5e3"},
		{"e-notation -2.5e3", "-2.5e3", "-2.5e3"},
		{"E-notation 2.5E", "2.5E", "2.5"},
		{"E-notation 2.5E-", "2.5E-", "2.5"},
		{"E-notation 2.5E3", "2.5E3", "2.5E3"},
		{"E-notation -2.5E3", "-2.5E3", "-2.5E3"},
		{"incomplete 12.e", "12.e", "12"},
		{"incomplete 12.34e", "12.34e", "12.34"},
		{"incomplete 5e", "5e", "5"},
		// Strings
		{"incomplete string", `"abc`, `"abc"`},
		{"escape sequences", `"value with \"quoted\" text and \\ escape`, `"value with \"quoted\" text and \\ escape"`},
		{"incomplete escape", `"value with \`, `"value with "`},
		{"unicode chars", "\"value with unicode \u003C\"", "\"value with unicode \u003C\""},
		{"partial unicode escape", `"value with unicode \u00`, `"value with unicode "`},
		{"complete unicode escape", `"value with unicode \u003C`, `"value with unicode \u003C"`},
		// Arrays
		{"incomplete array", "[", "[]"},
		{"closing after number", "[[1], [2", "[[1], [2]]"},
		{"closing after string", `[["1"], ["2`, `[["1"], ["2"]]`},
		{"closing after literal", "[[false], [nu", "[[false], [null]]"},
		{"closing after array", "[[[]], [[]", "[[[]], [[]]]"},
		{"closing after object", "[[{}], [{", "[[{}], [{}]]"},
		{"trailing comma", "[1, ", "[1]"},
		{"closing array", "[[], 123", "[[], 123]"},
		// Objects
		{"keys without values", `{"key":`, "{}"},
		{"obj closing after number", `{"a": {"b": 1}, "c": {"d": 2`, `{"a": {"b": 1}, "c": {"d": 2}}`},
		{"obj closing after string", `{"a": {"b": "1"}, "c": {"d": 2`, `{"a": {"b": "1"}, "c": {"d": 2}}`},
		{"obj closing after literal", `{"a": {"b": false}, "c": {"d": 2`, `{"a": {"b": false}, "c": {"d": 2}}`},
		{"obj closing after array", `{"a": {"b": []}, "c": {"d": 2`, `{"a": {"b": []}, "c": {"d": 2}}`},
		{"obj closing after object", `{"a": {"b": {}}, "c": {"d": 2`, `{"a": {"b": {}}, "c": {"d": 2}}`},
		{"partial keys first", `{"ke`, "{}"},
		{"partial keys second", `{"k1": 1, "k2`, `{"k1": 1}`},
		{"partial keys with colon", `{"k1": 1, "k2":`, `{"k1": 1}`},
		{"trailing whitespace", `{"key": "value"  `, `{"key": "value"}`},
		{"closing after empty object", `{"a": {"b": {}`, `{"a": {"b": {}}}`},
		// Nesting
		{"nested arrays with numbers", "[1, [2, 3, [", "[1, [2, 3, []]]"},
		{"nested arrays with literals", "[false, [true, [", "[false, [true, []]]"},
		{"nested objects", `{"key": {"subKey":`, `{"key": {}}`},
		{"nested objects with numbers", `{"key": 123, "key2": {"subKey":`, `{"key": 123, "key2": {}}`},
		{"nested objects with literals", `{"key": null, "key2": {"subKey":`, `{"key": null, "key2": {}}`},
		{"arrays within objects", `{"key": [1, 2, {`, `{"key": [1, 2, {}]}`},
		{"objects within arrays", `[1, 2, {"key": "value",`, `[1, 2, {"key": "value"}]`},
		{"nested arrays and objects", `{"a": {"b": ["c", {"d": "e",`, `{"a": {"b": ["c", {"d": "e"}]}}`},
		{"deeply nested objects", `{"a": {"b": {"c": {"d":`, `{"a": {"b": {"c": {}}}}`},
		{"potential nested array", `{"a": 1, "b": [`, `{"a": 1, "b": []}`},
		{"potential nested object", `{"a": 1, "b": {`, `{"a": 1, "b": {}}`},
		{"potential nested string", `{"a": 1, "b": "`, `{"a": 1, "b": ""}`},
		// Regressions
		{"complex nesting", "{\n  \"a\": [\n    {\n      \"a1\": \"v1\",\n      \"a2\": \"v2\",\n      \"a3\": \"v3\"\n    }\n  ],\n  \"b\": [\n    {\n      \"b1\": \"n", "{\n  \"a\": [\n    {\n      \"a1\": \"v1\",\n      \"a2\": \"v2\",\n      \"a3\": \"v3\"\n    }\n  ],\n  \"b\": [\n    {\n      \"b1\": \"n\"}]}"},
		{"empty objects nested", `{"type":"div","children":[{"type":"Card","props":{`, `{"type":"div","children":[{"type":"Card","props":{}}]}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotBytes, err := Complete([]byte(tc.input), WithCompleteLiterals())
			if err != nil {
				t.Fatalf("Complete(%q) err = %v", tc.input, err)
			}
			got := string(gotBytes)
			if tc.want == "" {
				if got != "" {
					t.Fatalf("Complete(%q) = %q, want empty", tc.input, got)
				}
				return
			}
			var gotVal, wantVal any
			if err := json.Unmarshal([]byte(got), &gotVal); err != nil {
				t.Fatalf("Complete(%q) = %q is invalid JSON: %v", tc.input, got, err)
			}
			if err := json.Unmarshal([]byte(tc.want), &wantVal); err != nil {
				t.Fatalf("want %q is invalid JSON: %v", tc.want, err)
			}
			if !reflect.DeepEqual(gotVal, wantVal) {
				t.Fatalf("Complete(%q) = %q (val=%#v), want %q (val=%#v)", tc.input, got, gotVal, tc.want, wantVal)
			}
		})
	}
}

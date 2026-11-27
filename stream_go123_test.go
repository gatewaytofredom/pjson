//go:build go1.23

package pjson_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/gatewaytofredom/pjson"
)

func TestStream(t *testing.T) {
	var nameBuf strings.Builder
	for ev, err := range pjson.Stream(strings.NewReader(`{"name":"Streamed","count":9}`)) {
		if err != nil {
			t.Fatalf("Stream error: %v", err)
		}
		if ev.Kind == pjson.EventStringDelta && ev.Path == "name" {
			nameBuf.WriteString(ev.Value)
		}
	}
	if nameBuf.String() != "Streamed" {
		t.Fatalf("Stream name mismatch: %q", nameBuf.String())
	}
}

func ExampleStream() {
	r := strings.NewReader(`{"ok":true,"n":42}`)
	for ev, err := range pjson.Stream(r) {
		if err != nil {
			panic(err)
		}
		if ev.Kind == pjson.EventBool || ev.Kind == pjson.EventNumber {
			fmt.Printf("%s=%s\n", ev.Path, ev.Value)
		}
	}
	// Output:
	// ok=true
	// n=42
}

package pjson_test

import (
	"fmt"
	"io"
	"strings"

	"github.com/gatewaytofredom/pjson"
)

func ExampleParser_FeedRaw() {
	p := pjson.New(pjson.WithDisableSnapshot())

	var summary strings.Builder
	_ = p.FeedRaw([]byte(`{"title":"Demo","summary":"hello `), func(ev pjson.RawEvent) {
		if ev.Kind == pjson.EventStringDelta && string(ev.Path) == "summary" {
			summary.Write(ev.Value)
		}
	})
	_ = p.FeedRaw([]byte(`world"}`), func(ev pjson.RawEvent) {
		if ev.Kind == pjson.EventStringDelta && string(ev.Path) == "summary" {
			summary.Write(ev.Value)
		}
	})

	fmt.Println(summary.String())
	// Output: hello world
}

func ExampleParser_Unmarshal() {
	type Reply struct {
		Title string   `json:"title"`
		Items []string `json:"items"`
	}

	p := pjson.New(pjson.WithMarkdownFence())
	_, _ = io.WriteString(p, "```json\n{\"title\":\"Plan\",\"items\":[\"step 1\",\"step 2")

	var partial Reply
	_ = p.Unmarshal(&partial)
	fmt.Printf("%s: %v\n", partial.Title, partial.Items)
	// Output: Plan: [step 1 step 2]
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

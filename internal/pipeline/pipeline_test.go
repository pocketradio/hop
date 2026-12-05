package pipeline

import (
	"encoding/json"
	"testing"

	"github.com/abhi/hop/internal/store"
)

func TestFetchResultCarriesBoundedParserInput(t *testing.T) {
	want := FetchResult{
		URL: "https://example.com", Host: "example.com", Depth: 2,
		Page: store.Page{URL: "https://example.com", Status: 200, ContentType: "text/html"},
		Body: []byte("<html>ok</html>"), DelayNanos: 1_000_000, Retries: 1,
	}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var got FetchResult
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if string(got.Body) != string(want.Body) || got.URL != want.URL || got.Depth != want.Depth {
		t.Fatalf("got=%+v want=%+v", got, want)
	}
}

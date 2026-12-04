package crawler

import (
	"net/url"
	"testing"
)

func TestParse(t *testing.T) {
	base, _ := url.Parse("https://example.com/docs/page")
	doc, err := Parse([]byte(`<html><head><title>Example</title></head><body><p>Hello</p><a href="../about">About</a><script>hidden</script></body></html>`), base)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Title != "Example" || doc.TextLength != 17 || len(doc.Links) != 1 || doc.Links[0].String() != "https://example.com/about" {
		t.Fatalf("unexpected document: %+v", doc)
	}
}

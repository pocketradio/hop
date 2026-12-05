package crawler

import (
	"errors"
	"testing"

	"github.com/abhi/hop/internal/pipeline"
)

func TestDeliveryKeyUsesLogicalURLAcrossLeaseRedelivery(t *testing.T) {
	first := deliveryKey("https://example.com/a", "lease-1")
	second := deliveryKey("https://example.com/a", "lease-2")
	if first != second {
		t.Fatalf("redelivery keys differ: %q != %q", first, second)
	}
}

func TestParseMessagePreservesFetchFailureCategory(t *testing.T) {
	c := &Crawler{}
	result, err := c.parseMessage(pipeline.FetchResult{
		URL:       "https://example.com/page",
		Host:      "example.com",
		Error:     "blocked by policy",
		ErrorKind: "robots",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(result.err, errRobotsBlocked) {
		t.Fatalf("err=%v, want robots classification", result.err)
	}
}

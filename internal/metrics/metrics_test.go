package metrics

import (
	"errors"
	"testing"
	"time"
)

func TestMetricsRecordCrawlerOutcomes(t *testing.T) {
	metrics := New()
	metrics.RecordOutcome(nil, "", 2, true, false)
	metrics.RecordOutcome(errors.New("blocked"), "robots", 0, false, true)
	metrics.Discovered.Inc()
	metrics.ObserveFetch(10 * time.Millisecond)
	metrics.ObserveParse(2 * time.Millisecond)
	metrics.ObserveFrontier(3, 1)
	metrics.ActiveFetches.Inc()
	metrics.ActiveFetches.Dec()
	if _, err := metrics.Registry.Gather(); err != nil {
		t.Fatal(err)
	}
}

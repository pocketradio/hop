package main

import (
	"net/http"
	"testing"
	"time"
)

func TestBuildReportRecordsWorkloadAndRate(t *testing.T) {
	start := time.Now().Add(-time.Second)
	report := buildReport("abc123", 4, 10, 8, 40, 2, start)
	if report.Commit != "abc123" || report.Hosts != 4 || report.Requests != 40 || report.Failures != 2 || report.PagesPerSec <= 0 {
		t.Fatalf("report=%+v", report)
	}
}

func TestBenchmarkCountsNonSuccessStatus(t *testing.T) {
	for _, test := range []struct {
		status  int
		success bool
	}{
		{http.StatusOK, true},
		{http.StatusMultipleChoices, false},
		{http.StatusBadGateway, false},
	} {
		if got := successfulStatus(test.status); got != test.success {
			t.Fatalf("status %d success=%v, want %v", test.status, got, test.success)
		}
	}
}

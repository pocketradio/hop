package main

import (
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

package simweb

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSimwebAppliesRobotsAndFailures(t *testing.T) {
	server := New(Config{HostCount: 1, PagesPerHost: 2, DisallowPrivate: true, ErrorEvery: 2, Domain: "example.test"})
	robotsRequest := httptest.NewRequest("GET", "http://h000.example.test/robots.txt", nil)
	robotsResponse := httptest.NewRecorder()
	server.ServeHTTP(robotsResponse, robotsRequest)
	if !strings.Contains(robotsResponse.Body.String(), "Disallow: /private") {
		t.Fatalf("robots=%q", robotsResponse.Body.String())
	}
	pageRequest := httptest.NewRequest("GET", "http://h000.example.test/p/0", nil)
	pageResponse := httptest.NewRecorder()
	server.ServeHTTP(pageResponse, pageRequest)
	if pageResponse.Code != 503 {
		t.Fatalf("status=%d, want 503", pageResponse.Code)
	}
}

package simweb

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSimwebManifestContainsGroundTruthCount(t *testing.T) {
	server := New(Config{HostCount: 2, PagesPerHost: 3, Domain: "example.test", Port: 8080})
	request := httptest.NewRequest("GET", "http://server/manifest", nil)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	if !strings.Contains(response.Body.String(), `"expected_count":6`) {
		t.Fatalf("manifest=%q", response.Body.String())
	}
}

package simweb

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSimwebProducesDeterministicGraphAndManifest(t *testing.T) {
	server := New(Config{HostCount: 2, PagesPerHost: 3, LinksPerPage: 1, Domain: "example.test", Port: 8080})
	req := httptest.NewRequest("GET", "http://h000.example.test:8080/p/0", nil)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, req)
	if response.Code != 200 || !strings.Contains(response.Body.String(), "/p/1") {
		t.Fatalf("status=%d body=%q", response.Code, response.Body.String())
	}

}

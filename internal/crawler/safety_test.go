package crawler

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhi/hop/internal/store"
)

func TestRobotsRulesChooseLongestMatchingRule(t *testing.T) {
	rules := parseRobots("User-agent: test\nDisallow: /private\nAllow: /private/public\n")
	if rules.allowed("/private/page", "test/1.0") {
		t.Fatal("expected private page to be blocked")
	}
	if !rules.allowed("/private/public", "test/1.0") {
		t.Fatal("expected more specific allow rule to win")
	}
}

func TestCrawlerHonorsRobotsAndRetriesTransientResponses(t *testing.T) {
	var retries atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/robots.txt":
			_, _ = w.Write([]byte("User-agent: test\nDisallow: /private\n"))
		case "/private":
			t.Fatal("robots-blocked URL was fetched")
		case "/retry":
			if retries.Add(1) == 1 {
				http.Error(w, "try again", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte("ok"))
		}
	}))
	defer server.Close()

	c := New(Config{
		Timeout:         time.Second,
		MaxBody:         1024,
		UserAgent:       "test",
		MaxRetries:      1,
		RetryBackoff:    time.Millisecond,
		AllowPrivateIPs: true,
	}, &memoryStore{}, nil, slog.Default())
	privateURL, _ := url.Parse(server.URL + "/private")
	blocked := c.process(context.Background(), item{url: privateURL}, privateURL.Hostname())
	if !errors.Is(blocked.err, errRobotsBlocked) {
		t.Fatalf("err=%v, want robots block", blocked.err)
	}

	retryURL, _ := url.Parse(server.URL + "/retry")
	result := c.process(context.Background(), item{url: retryURL}, retryURL.Hostname())
	if result.err != nil || result.retries != 1 {
		t.Fatalf("result=%+v, want one successful retry", result)
	}
}

func TestSafeTransportRejectsPrivateAddress(t *testing.T) {
	transport := newSafeTransport(time.Minute, false)
	_, err := transport.dialContext(context.Background(), "tcp", net.JoinHostPort("127.0.0.1", "80"))
	if !errors.Is(err, errSSRFBlocked) {
		t.Fatalf("err=%v, want SSRF block", err)
	}
}

func TestSafeTransportCachesDNSResults(t *testing.T) {
	resolver := &countingResolver{}
	transport := newSafeTransport(time.Minute, true)
	transport.resolver = resolver
	if _, err := transport.lookup(context.Background(), "example.test"); err != nil {
		t.Fatal(err)
	}
	if _, err := transport.lookup(context.Background(), "example.test"); err != nil {
		t.Fatal(err)
	}
	if resolver.calls.Load() != 1 {
		t.Fatalf("resolver calls=%d, want 1", resolver.calls.Load())
	}
}

func TestCrawlerSendsConditionalValidators(t *testing.T) {
	var conditional atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/robots.txt" {
			return
		}
		if r.Header.Get("If-None-Match") == `"v1"` {
			conditional.Store(true)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		_, _ = w.Write([]byte("first version"))
	}))
	defer server.Close()

	pages := &validatorMemoryStore{validators: store.Validators{ETag: `"v1"`}}
	c := New(Config{Timeout: time.Second, MaxBody: 1024, UserAgent: "test", AllowPrivateIPs: true}, pages, nil, slog.Default())
	u, _ := url.Parse(server.URL)
	result := c.process(context.Background(), item{url: u}, u.Hostname())
	if result.err != nil || result.page.Status != http.StatusNotModified || !conditional.Load() {
		t.Fatalf("result=%+v conditional=%v", result, conditional.Load())
	}
}

type countingResolver struct{ calls atomic.Int32 }

func (r *countingResolver) LookupIPAddr(context.Context, string) ([]net.IPAddr, error) {
	r.calls.Add(1)
	return []net.IPAddr{{IP: net.ParseIP("192.0.2.1")}}, nil
}

type validatorMemoryStore struct {
	memoryStore
	validators store.Validators
}

func (s *validatorMemoryStore) LatestValidators(context.Context, string) (store.Validators, error) {
	return s.validators, nil
}

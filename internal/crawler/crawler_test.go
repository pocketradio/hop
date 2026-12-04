package crawler

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/abhi/hop/internal/store"
)

type memoryStore struct{ pages []store.Page }

func (s *memoryStore) SavePage(_ context.Context, page store.Page) error {
	s.pages = append(s.pages, page)
	return nil
}

func TestRunCrawlsLinksAndRespectsPageLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`<a href="/about">about</a>`))
		case "/about":
			_, _ = w.Write([]byte(`<title>About</title>done`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	pages := &memoryStore{}
	c := New(Config{Concurrency: 2, MaxPages: 2, MaxDepth: 2, MinDelay: 0, Timeout: time.Second, MaxBody: 1024, UserAgent: "test", AllowPrivateIPs: true}, pages, nil, slog.Default())
	stats, err := c.Run(context.Background(), []string{server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Fetched != 2 || len(pages.pages) != 2 {
		t.Fatalf("stats=%+v pages=%d", stats, len(pages.pages))
	}
}

package frontier

import (
	"context"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/abhi/hop/internal/store"
	"github.com/redis/go-redis/v9"
)

type memoryURLStore struct {
	mu      sync.Mutex
	records map[string]store.URLRecord
	status  map[string]string
}

func newMemoryURLStore() *memoryURLStore {
	return &memoryURLStore{records: make(map[string]store.URLRecord), status: make(map[string]string)}
}

func (s *memoryURLStore) RecordURL(_ context.Context, record store.URLRecord) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[record.URL]; ok {
		return false, nil
	}
	s.records[record.URL] = record
	s.status[record.URL] = "queued"
	return true, nil
}

func (s *memoryURLStore) MarkURL(_ context.Context, rawURL, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status[rawURL] = status
	return nil
}

func (s *memoryURLStore) URLStatus(_ context.Context, rawURL string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status[rawURL], nil
}

func (s *memoryURLStore) SavePendingURL(_ context.Context, record store.URLRecord) error {
	return nil
}

func (s *memoryURLStore) QueuedURLs(_ context.Context, limit int) ([]store.URLRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var records []store.URLRecord
	for _, record := range s.records {
		if s.status[record.URL] == "queued" && len(records) < limit {
			records = append(records, record)
		}
	}
	return records, nil
}

func (s *memoryURLStore) TakePendingURLs(_ context.Context, _ string, _ int) ([]store.URLRecord, error) {
	return nil, nil
}

func (s *memoryURLStore) Outstanding(_ context.Context) (int64, int64, error) { return 0, 0, nil }

func TestPatternSignature(t *testing.T) {
	u, _ := url.Parse("https://example.com/cal/2026?month=12&page=3")
	if got, want := patternSignature(u), "/cal/#?month=#&page=#"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestValidateRejectsTrapLikeURL(t *testing.T) {
	cfg := Config{MaxURLLength: 100, MaxDepth: 3, MaxPathSegments: 5, MaxQueryParameters: 2, MaxRepeatedSegment: 2}
	if _, _, err := validate("https://example.com/a/a/a", 0, cfg); err == nil {
		t.Fatal("expected repeated segment rejection")
	}
	if _, _, err := validate("https://example.com/a?x=1&y=2&z=3", 0, cfg); err == nil {
		t.Fatal("expected query parameter rejection")
	}
}

func TestSplitItem(t *testing.T) {
	depth, raw, ok := splitItem("2|https://example.com/a")
	if !ok || depth != 2 || raw != "https://example.com/a" {
		t.Fatalf("unexpected split: %d %q %v", depth, raw, ok)
	}
}

func TestRedisFrontierIntegration(t *testing.T) {
	addr := os.Getenv("HOP_REDIS_ADDR")
	if addr == "" {
		t.Skip("set HOP_REDIS_ADDR to run Redis integration tests")
	}
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: addr})
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	frontier := New(client, newMemoryURLStore(), Config{
		Prefix:             "hop:test:" + time.Now().Format("150405.000000000"),
		QueueCapacity:      10,
		LeaseTTL:           25 * time.Millisecond,
		MaxURLLength:       2048,
		MaxDepth:           5,
		MaxPathSegments:    15,
		MaxQueryParameters: 10,
		MaxRepeatedSegment: 2,
		MaxPagesPerHost:    100,
		MaxPagesPerPattern: 100,
	})
	first := "https://example.com/first"
	second := "https://example.com/second"
	if ok, err := frontier.Enqueue(ctx, first, 0); err != nil || !ok {
		t.Fatalf("enqueue first: %v %v", ok, err)
	}
	if ok, err := frontier.Enqueue(ctx, second, 1); err != nil || !ok {
		t.Fatalf("enqueue second: %v %v", ok, err)
	}
	job, ok, err := frontier.Lease(ctx)
	if err != nil || !ok {
		t.Fatalf("lease first: %v %v", ok, err)
	}
	if _, ok, err := frontier.Lease(ctx); err != nil || ok {
		t.Fatalf("expected host parking, got ok=%v err=%v", ok, err)
	}
	if err := frontier.Ack(ctx, job, true, 0); err != nil {
		t.Fatal(err)
	}
	secondJob, ok, err := frontier.Lease(ctx)
	if err != nil || !ok {
		t.Fatalf("lease second: %v %v", ok, err)
	}
	if err := frontier.Ack(ctx, secondJob, true, 0); err != nil {
		t.Fatal(err)
	}
	if ok, err := frontier.EnqueueRecrawl(ctx, first, 0); err != nil || !ok {
		t.Fatalf("enqueue recrawl: %v %v", ok, err)
	}
	recrawl, ok, err := frontier.Lease(ctx)
	if err != nil || !ok || recrawl.URL != first {
		t.Fatalf("lease recrawl: %+v %v %v", recrawl, ok, err)
	}
	if err := frontier.Ack(ctx, recrawl, true, 0); err != nil {
		t.Fatal(err)
	}

	third := "https://example.com/third"
	if ok, err := frontier.Enqueue(ctx, third, 0); err != nil || !ok {
		t.Fatalf("enqueue third: %v %v", ok, err)
	}
	leased, ok, err := frontier.Lease(ctx)
	if err != nil || !ok {
		t.Fatalf("lease third: %v %v", ok, err)
	}
	time.Sleep(35 * time.Millisecond)
	if count, err := frontier.RecoverExpired(ctx); err != nil || count == 0 {
		t.Fatalf("recover expired: %d %v", count, err)
	}
	recovered, ok, err := frontier.Lease(ctx)
	if err != nil || !ok || recovered.URL != leased.URL {
		t.Fatalf("recovered lease: %+v %v %v", recovered, ok, err)
	}
}

func TestRedisFrontierShardOwnership(t *testing.T) {
	addr := os.Getenv("HOP_REDIS_ADDR")
	if addr == "" {
		t.Skip("set HOP_REDIS_ADDR to run Redis integration tests")
	}
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: addr})
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	shard := func(host string) int {
		if host == "b.example.com" {
			return 1
		}
		return 0
	}
	base := Config{
		Prefix:             "hop:shards:" + time.Now().Format("150405.000000000"),
		QueueCapacity:      10,
		LeaseTTL:           time.Second,
		MaxURLLength:       2048,
		MaxDepth:           5,
		MaxPathSegments:    15,
		MaxQueryParameters: 10,
		MaxRepeatedSegment: 2,
		MaxPagesPerHost:    100,
		MaxPagesPerPattern: 100,
		Shard:              shard,
	}
	worker0Config := base
	worker0Config.OwnedShards = []int{0}
	worker1Config := base
	worker1Config.OwnedShards = []int{1}
	urls := newMemoryURLStore()
	worker0 := New(client, urls, worker0Config)
	worker1 := New(client, urls, worker1Config)
	for _, rawURL := range []string{"https://a.example.com/page", "https://b.example.com/page"} {
		if ok, err := worker0.Enqueue(ctx, rawURL, 0); err != nil || !ok {
			t.Fatalf("enqueue %s: %v %v", rawURL, ok, err)
		}
	}
	job0, ok, err := worker0.Lease(ctx)
	if err != nil || !ok || job0.Host != "a.example.com" {
		t.Fatalf("worker 0 lease: %+v %v %v", job0, ok, err)
	}
	if _, ok, err := worker0.Lease(ctx); err != nil || ok {
		t.Fatalf("worker 0 leased an unowned host: %v %v", ok, err)
	}
	job1, ok, err := worker1.Lease(ctx)
	if err != nil || !ok || job1.Host != "b.example.com" {
		t.Fatalf("worker 1 lease: %+v %v %v", job1, ok, err)
	}
	if job0.Item == job1.Item {
		t.Fatal("workers leased the same item")
	}
}

package store

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestPostgresContentAndRecrawlRecords(t *testing.T) {
	dsn := os.Getenv("HOP_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set HOP_POSTGRES_DSN to run PostgreSQL integration tests")
	}
	ctx := context.Background()
	db, err := OpenPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.EnsureSchema(ctx); err != nil {
		t.Fatal(err)
	}

	suffix := time.Now().UnixNano()
	first := "https://phase-six.example/first-" + fmt.Sprint(suffix)
	second := "https://phase-six.example/second-" + fmt.Sprint(suffix)
	page := Page{URL: first, FetchedAt: time.Now().Unix(), Status: 200, BodyHash: "exact", SimHash: "0000000000000001"}
	if err := db.SavePage(ctx, page); err != nil {
		t.Fatal(err)
	}
	if duplicate, err := db.FindExactDuplicate(ctx, second, "exact"); err != nil || duplicate != first {
		t.Fatalf("exact duplicate=%q err=%v", duplicate, err)
	}
	if err := db.SavePage(ctx, Page{URL: second, FetchedAt: time.Now().Unix(), Status: 200, BodyHash: "other", SimHash: "0000000000000003"}); err != nil {
		t.Fatal(err)
	}
	if duplicate, err := db.FindNearDuplicate(ctx, "https://phase-six.example/third", "0000000000000007", 2); err != nil || duplicate == "" {
		t.Fatalf("near duplicate=%q err=%v", duplicate, err)
	}
	if _, err := db.ScheduleStalePages(ctx, 0, 10); err != nil {
		t.Fatal(err)
	}
	records, err := db.TakeDueRecrawls(ctx, 10)
	if err != nil || len(records) == 0 {
		t.Fatalf("recrawls=%d err=%v", len(records), err)
	}
}

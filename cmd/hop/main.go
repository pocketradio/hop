package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"time"

	"github.com/abhi/hop/internal/crawler"
	"github.com/abhi/hop/internal/store"
)

type seeds []string

func (s *seeds) String() string { return "" }

func (s *seeds) Set(value string) error {
	*s = append(*s, value)
	return nil
}

func main() {
	var seedURLs seeds
	var (
		dsn         = flag.String("postgres-dsn", os.Getenv("HOP_POSTGRES_DSN"), "PostgreSQL connection string")
		rawDir      = flag.String("raw-dir", "data/raw", "directory for raw pages")
		concurrency = flag.Int("concurrency", 8, "maximum concurrent fetches")
		maxPages    = flag.Int("max-pages", 100, "maximum pages to crawl")
		maxDepth    = flag.Int("max-depth", 10, "maximum link depth")
		minDelay    = flag.Duration("min-delay", time.Second, "minimum delay between requests to one host")
		timeout     = flag.Duration("timeout", 15*time.Second, "request timeout")
		maxBody     = flag.Int64("max-body", 10<<20, "maximum response body size")
		userAgent   = flag.String("user-agent", "Hop/0.1 (+https://github.com/abhi/hop)", "crawler user agent")
	)
	flag.Var(&seedURLs, "seed", "seed URL; repeat for multiple seeds")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if *dsn == "" || len(seedURLs) == 0 {
		logger.Error("postgres-dsn and at least one seed are required")
		os.Exit(2)
	}
	if *concurrency < 1 || *maxPages < 1 || *maxDepth < 0 || *maxBody < 1 {
		logger.Error("concurrency, max-pages, and max-body must be positive; max-depth cannot be negative")
		os.Exit(2)
	}

	ctx := context.Background()
	db, err := store.OpenPostgres(ctx, *dsn)
	if err != nil {
		logger.Error("open postgres", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	if err := db.EnsureSchema(ctx); err != nil {
		logger.Error("ensure postgres schema", "error", err)
		os.Exit(1)
	}

	raw := store.NewFileStore(*rawDir)
	c := crawler.New(crawler.Config{
		Concurrency: *concurrency,
		MaxPages:    *maxPages,
		MaxDepth:    *maxDepth,
		MinDelay:    *minDelay,
		Timeout:     *timeout,
		MaxBody:     *maxBody,
		UserAgent:   *userAgent,
	}, db, raw, logger)

	stats, err := c.Run(ctx, seedURLs)
	if err != nil {
		logger.Error("crawl failed", "error", err)
		os.Exit(1)
	}
	logger.Info("crawl complete", "fetched", stats.Fetched, "failed", stats.Failed, "discovered", stats.Discovered)
}

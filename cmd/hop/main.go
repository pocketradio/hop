package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/abhi/hop/internal/admission"
	"github.com/abhi/hop/internal/cluster"
	"github.com/abhi/hop/internal/crawler"
	"github.com/abhi/hop/internal/frontier"
	"github.com/abhi/hop/internal/metrics"
	"github.com/abhi/hop/internal/pipeline"
	"github.com/abhi/hop/internal/runctx"
	"github.com/abhi/hop/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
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
		dsn                = flag.String("postgres-dsn", os.Getenv("HOP_POSTGRES_DSN"), "PostgreSQL connection string")
		redisAddr          = flag.String("redis-addr", "localhost:6379", "Redis address")
		redisPrefix        = flag.String("redis-prefix", "hop", "Redis key namespace")
		rawDir             = flag.String("raw-dir", "data/raw", "directory for raw pages")
		concurrency        = flag.Int("concurrency", 8, "maximum concurrent fetches")
		maxPages           = flag.Int("max-pages", 100, "maximum pages to crawl")
		maxDepth           = flag.Int("max-depth", 10, "maximum link depth")
		minDelay           = flag.Duration("min-delay", time.Second, "minimum delay between requests to one host")
		timeout            = flag.Duration("timeout", 15*time.Second, "request timeout")
		maxBody            = flag.Int64("max-body", 10<<20, "maximum response body size")
		userAgent          = flag.String("user-agent", "Hop/0.1 (+https://github.com/abhi/hop)", "crawler user agent")
		robotsTTL          = flag.Duration("robots-ttl", 10*time.Minute, "robots.txt cache duration")
		dnsCacheTTL        = flag.Duration("dns-cache-ttl", time.Minute, "DNS cache duration")
		maxRetries         = flag.Int("max-retries", 2, "maximum transient fetch retries")
		retryBackoff       = flag.Duration("retry-backoff", time.Second, "base transient retry delay")
		allowPrivateIPs    = flag.Bool("allow-private-ips", false, "allow private and loopback addresses for local testing")
		natsURL            = flag.String("nats-url", "", "NATS server URL; empty disables remote admission")
		workerID           = flag.String("worker-id", defaultWorkerID(), "worker identity")
		workers            = flag.String("workers", "", "comma-separated worker identities")
		shardCount         = flag.Int("shard-count", 32, "number of logical host shards")
		parserConcurrency  = flag.Int("parser-concurrency", 2, "maximum concurrent parser workers")
		fetchQueueCapacity = flag.Int("fetch-queue-capacity", 16, "maximum fetch results waiting for parsing")
		metricsAddr        = flag.String("metrics-addr", "127.0.0.1:9090", "localhost address for metrics and pprof; empty disables")
		recrawlAfter       = flag.Duration("recrawl-after", 0, "schedule pages older than this duration for recrawling")
		stayAlive          = flag.Bool("stay-alive", false, "keep the worker process alive after the crawl is drained")
		drainWait          = flag.Duration("drain-wait", 2*time.Second, "grace period for late distributed admissions after local idle")
		runID              = flag.String("run-id", "", "logical crawl run identity; generated when empty")
	)
	flag.Var(&seedURLs, "seed", "seed URL; repeat for multiple seeds")
	flag.Parse()

	crawlID := *runID
	if crawlID == "" {
		crawlID = fmt.Sprintf("%d", time.Now().UnixNano())
	}
	crawlID = strings.NewReplacer("/", "-", ":", "-", " ", "-").Replace(crawlID)
	*redisPrefix = *redisPrefix + ":" + crawlID
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil)).With("crawl_id", crawlID, "worker_id", *workerID, "shard_count", *shardCount)
	if *dsn == "" || (len(seedURLs) == 0 && !*stayAlive) {
		logger.Error("postgres-dsn and at least one seed are required unless stay-alive is enabled")
		os.Exit(2)
	}
	if *concurrency < 1 || *parserConcurrency < 1 || *fetchQueueCapacity < 1 || *maxPages < 1 || *maxDepth < 0 || *maxBody < 1 || *maxRetries < 0 || *retryBackoff < 0 {
		logger.Error("concurrency, max-pages, and max-body must be positive; max-depth and max-retries cannot be negative")
		os.Exit(2)
	}
	workerList := splitWorkers(*workers)
	routing := cluster.NewRouting(*workerID, *shardCount, workerList)
	logger.Info("worker routing", "owned_shards", routing.OwnedShards())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx := runctx.WithID(ctx, crawlID)
	db, err := store.OpenPostgres(runCtx, *dsn)
	if err != nil {
		logger.Error("open postgres", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	if err := db.EnsureSchema(runCtx); err != nil {
		logger.Error("ensure postgres schema", "error", err)
		os.Exit(1)
	}
	redisClient := redis.NewClient(&redis.Options{Addr: *redisAddr})
	defer redisClient.Close()
	if err := redisClient.Ping(runCtx).Err(); err != nil {
		logger.Error("connect to redis", "error", err)
		os.Exit(1)
	}
	frontierStore := frontier.New(redisClient, db, frontier.Config{
		Prefix:             *redisPrefix,
		QueueCapacity:      1000,
		LeaseTTL:           30 * time.Second,
		MaxURLLength:       2048,
		MaxDepth:           *maxDepth,
		MaxPathSegments:    15,
		MaxQueryParameters: 10,
		MaxRepeatedSegment: 2,
		MaxPagesPerHost:    100000,
		MaxPagesPerPattern: 10000,
		Shard:              routing.Shard,
		OwnedShards:        routing.OwnedShards(),
	})
	if *recrawlAfter > 0 {
		scheduled, err := db.ScheduleStalePages(runCtx, int64(recrawlAfter.Seconds()), *maxPages)
		if err != nil {
			logger.Error("schedule recrawls", "error", err)
			os.Exit(1)
		}
		requeued, err := frontierStore.RequeueDueRecrawls(runCtx, *maxPages)
		if err != nil {
			logger.Error("requeue recrawls", "error", err)
			os.Exit(1)
		}
		logger.Info("recrawls scheduled", "scheduled", scheduled, "requeued", requeued)
	}
	if len(seedURLs) == 0 {
		rebuilt, err := frontierStore.Rebuild(runCtx, *maxPages)
		if err != nil {
			logger.Error("rebuild queued frontier", "error", err)
			os.Exit(1)
		}
		if rebuilt > 0 {
			logger.Info("rebuilt queued frontier", "urls", rebuilt)
		}
	}
	var natsConn *nats.Conn
	var publisher *admission.JetStream
	var fetchPipeline *pipeline.JetStream
	if *natsURL != "" {
		natsConn, err = nats.Connect(*natsURL)
		if err != nil {
			logger.Error("connect to nats", "error", err)
			os.Exit(1)
		}
		defer natsConn.Close()
		publisher, err = admission.NewJetStream(natsConn, "HOP_ADMISSION", "hop.admission", crawlID)
		if err != nil {
			logger.Error("create nats admission stream", "error", err)
			os.Exit(1)
		}
		fetchPipeline, err = pipeline.NewJetStream(natsConn, "HOP_FETCH_PARSE_"+*workerID, "hop.fetch.results."+*workerID, crawlID)
		if err != nil {
			logger.Error("create fetch parse stream", "error", err)
			os.Exit(1)
		}
	}
	router := admission.NewRouter(routing, frontierStore, publisher)
	if publisher != nil {
		for _, shard := range router.OwnedShards() {
			go func(shard int) {
				err := publisher.Consume(runCtx, shard, fmt.Sprintf("worker-%s-shard-%d", *workerID, shard), func(ctx context.Context, message admission.Message) error {
					_, err := router.EnqueueLocal(ctx, message)
					return err
				})
				if err != nil {
					logger.Error("consume admission shard", "shard", shard, "error", err)
				}
			}(shard)
		}
	}

	raw := store.NewFileStore(*rawDir)
	observability := metrics.New()
	observabilityServer := startObservability(*metricsAddr, observability, logger)
	if observabilityServer != nil {
		defer observabilityServer.Close()
	}
	c := crawler.New(crawler.Config{
		Concurrency:           *concurrency,
		RunID:                 crawlID,
		ParserConcurrency:     *parserConcurrency,
		FetchQueueCapacity:    *fetchQueueCapacity,
		MaxPages:              *maxPages,
		MaxDepth:              *maxDepth,
		MinDelay:              *minDelay,
		Timeout:               *timeout,
		MaxBody:               *maxBody,
		UserAgent:             *userAgent,
		RobotsTTL:             *robotsTTL,
		DNSCacheTTL:           *dnsCacheTTL,
		MaxRetries:            *maxRetries,
		RetryBackoff:          *retryBackoff,
		AllowPrivateIPs:       *allowPrivateIPs,
		Metrics:               observability,
		WaitForWork:           *drainWait,
		KeepAlive:             *stayAlive,
		LeaseRecoveryInterval: 5 * time.Second,
	}, db, raw, logger)

	var stats crawler.Stats
	if fetchPipeline != nil {
		stats, err = c.RunWithPipeline(runCtx, frontierStore, router, fetchPipeline, "parser", seedURLs)
	} else {
		stats, err = c.RunWithAdmission(runCtx, frontierStore, router, seedURLs)
	}
	if err != nil {
		logger.Error("crawl failed", "error", err)
		os.Exit(1)
	}
	logger.Info("crawl complete", "fetched", stats.Fetched, "failed", stats.Failed, "discovered", stats.Discovered, "duplicates", stats.Duplicates, "near_duplicates", stats.NearDuplicates)
	if *stayAlive {
		logger.Info("worker waiting for shutdown")
		<-ctx.Done()
	}
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return "worker-0"
	}
	return host
}

func splitWorkers(raw string) []string {
	if raw == "" {
		return nil
	}
	var workers []string
	for _, worker := range strings.Split(raw, ",") {
		if worker = strings.TrimSpace(worker); worker != "" {
			workers = append(workers, worker)
		}
	}
	return workers
}

package crawler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/abhi/hop/internal/dedupe"
	"github.com/abhi/hop/internal/metrics"
	"github.com/abhi/hop/internal/runctx"
	"github.com/abhi/hop/internal/store"
)

type Config struct {
	RunID                 string
	Concurrency           int // controls how many pages can be fetched at once. that many number of GORs launched. later this can be changed or add more worker pods
	ParserConcurrency     int
	FetchQueueCapacity    int
	MaxPages              int
	MaxDepth              int
	MinDelay              time.Duration
	Timeout               time.Duration
	MaxBody               int64
	UserAgent             string
	RobotsTTL             time.Duration
	DNSCacheTTL           time.Duration
	MaxRetries            int
	RetryBackoff          time.Duration
	AllowPrivateIPs       bool
	Metrics               *metrics.Metrics
	WaitForWork           time.Duration
	KeepAlive             bool
	LeaseRecoveryInterval time.Duration
}

type Stats struct {
	Fetched        int
	Failed         int
	Discovered     int
	RobotsBlocked  int
	SSRFBlocked    int
	DNSFailures    int
	Retries        int
	Duplicates     int
	NearDuplicates int
}

type item struct {
	url     *url.URL
	depth   int
	seq     uint64
	leaseID string
}

type result struct {
	item    item
	page    store.Page
	links   []*url.URL
	err     error
	body    []byte
	when    time.Time
	host    string
	delay   time.Duration
	retries int
}

type Crawler struct {
	cfg        Config
	pages      store.PageStore
	raw        *store.FileStore
	log        *slog.Logger
	client     *http.Client
	robots     *robotsChecker
	validators store.ValidatorStore
	content    store.ContentStore
	metrics    *metrics.Metrics
}

func New(cfg Config, pages store.PageStore, raw *store.FileStore, logger *slog.Logger) *Crawler {
	transport := newSafeTransport(cfg.DNSCacheTTL, cfg.AllowPrivateIPs)
	client := &http.Client{
		Timeout:   cfg.Timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}
	robotsClient := &http.Client{
		Timeout:   cfg.Timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}
	c := &Crawler{cfg: cfg, pages: pages, raw: raw, log: logger, client: client, metrics: cfg.Metrics}
	if validators, ok := pages.(store.ValidatorStore); ok {
		c.validators = validators
	}
	if content, ok := pages.(store.ContentStore); ok {
		c.content = content
	}
	c.robots = newRobotsChecker(robotsClient, cfg.UserAgent, cfg.RobotsTTL)
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return http.ErrUseLastResponse
		}
		allowed, err := c.robots.Allowed(req.Context(), req.URL)
		if err != nil {
			return err
		}
		if !allowed {
			return errRobotsBlocked
		}
		return nil
	}
	return c
}

func (c *Crawler) Run(ctx context.Context, rawSeeds []string) (Stats, error) {
	ctx = runctx.WithID(ctx, c.cfg.RunID)
	seen := make(map[string]struct{})
	queued := make([]item, 0, len(rawSeeds))
	var seq uint64
	for _, raw := range rawSeeds {
		u, err := Normalize(raw, nil)
		if err != nil {
			return Stats{}, fmt.Errorf("normalize seed %q: %w", raw, err)
		}
		key := u.String()
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		queued = append(queued, item{url: u, seq: seq})
		seq++
	}

	readyAt := make(map[string]time.Time)
	inFlight := make(map[string]bool)
	results := make(chan result, c.cfg.Concurrency)
	active := 0
	processed := 0
	stats := Stats{Discovered: len(queued)}

	for (len(queued) > 0 || active > 0) && processed < c.cfg.MaxPages {
		for active < c.cfg.Concurrency && processed+active < c.cfg.MaxPages {
			index, ok := nextReady(queued, readyAt, inFlight, time.Now())
			if !ok {
				break
			}
			job := queued[index]
			queued = append(queued[:index], queued[index+1:]...)
			host := job.url.Hostname()
			inFlight[host] = true
			active++
			go func() { results <- c.process(ctx, job, host) }()
		}

		if active == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		select {
		case <-ctx.Done():
			return stats, ctx.Err()
		case done := <-results:
			active--
			processed++
			inFlight[done.host] = false
			readyAt[done.host] = done.when.Add(c.cfg.MinDelay)
			if err := c.pages.SavePage(ctx, done.page); err != nil {
				return stats, err
			}
			if done.err != nil {
				stats.Failed++
				c.log.Warn("fetch failed", "url", done.page.URL, "error", done.err)
				continue
			}
			stats.Fetched++
			if len(done.links) == 0 || stats.Fetched >= c.cfg.MaxPages {
				continue
			}
			for _, link := range done.links {
				if done.item.depth+1 > c.cfg.MaxDepth || stats.Fetched+len(queued)+active >= c.cfg.MaxPages {
					break
				}
				key := link.String()
				if _, ok := seen[key]; ok {
					continue
				}
				seen[key] = struct{}{}
				queued = append(queued, item{url: link, depth: done.item.depth + 1, seq: seq})
				seq++
				stats.Discovered++
			}
		}
	}
	return stats, nil
}

func nextReady(queue []item, readyAt map[string]time.Time, inFlight map[string]bool, now time.Time) (int, bool) {
	best := -1
	for i, job := range queue {
		host := job.url.Hostname()
		if inFlight[host] || readyAt[host].After(now) {
			continue
		}
		if best == -1 || job.depth < queue[best].depth || (job.depth == queue[best].depth && job.seq < queue[best].seq) {
			best = i
		}
	}
	return best, best >= 0
}

func (c *Crawler) process(ctx context.Context, job item, host string) result {
	done := c.fetchPage(ctx, job, host)
	return c.parseFetched(done)
}

func deliveryKey(messageURL, leaseID string) string {
	if messageURL != "" {
		return messageURL
	}
	return leaseID
}

func (c *Crawler) fetchPage(ctx context.Context, job item, host string) result {
	when := time.Now()
	page := store.Page{URL: job.url.String(), FetchedAt: when.Unix()}
	allowed, err := c.robots.Allowed(ctx, job.url)
	if err != nil || !allowed {
		if err == nil {
			err = errRobotsBlocked
		}
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host, delay: c.cfg.MinDelay}
	}
	requestHeaders := make(http.Header)
	if c.validators != nil {
		validators, validatorErr := c.validators.LatestValidators(ctx, job.url.String())
		if validatorErr != nil {
			page.Err = validatorErr.Error()
			return result{item: job, page: page, err: validatorErr, when: when, host: host, delay: c.cfg.MinDelay}
		}
		if validators.ETag != "" {
			requestHeaders.Set("If-None-Match", validators.ETag)
		}
		if validators.LastModified != "" {
			requestHeaders.Set("If-Modified-Since", validators.LastModified)
		}
	}
	resp, retries, retryDelay, err := c.fetch(ctx, job.url, requestHeaders)
	if err != nil {
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
	}
	defer resp.Body.Close()
	page.Status = resp.StatusCode
	page.ContentType = resp.Header.Get("Content-Type")
	page.ETag = resp.Header.Get("ETag")
	page.LastModified = resp.Header.Get("Last-Modified")
	if resp.StatusCode == http.StatusNotModified {
		if page.ETag == "" {
			page.ETag = requestHeaders.Get("If-None-Match")
		}
		if page.LastModified == "" {
			page.LastModified = requestHeaders.Get("If-Modified-Since")
		}
		page.BodyHash = ""
		return result{item: job, page: page, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.cfg.MaxBody+1))
	if err != nil {
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
	}
	if int64(len(body)) > c.cfg.MaxBody {
		err = errors.New("response body exceeds limit")
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
	}
	hash := sha256.Sum256(body)
	page.BodyHash = hex.EncodeToString(hash[:])
	page.SimHash = dedupe.Encode(dedupe.SimHash(body))
	if c.content != nil {
		page.DuplicateOf, err = c.content.FindExactDuplicate(ctx, page.URL, page.BodyHash)
		if err != nil {
			page.Err = err.Error()
			return result{item: job, page: page, err: err, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
		}
		if page.DuplicateOf == "" {
			page.NearDuplicateOf, err = c.content.FindNearDuplicate(ctx, page.URL, page.SimHash, 3)
			if err != nil {
				page.Err = err.Error()
				return result{item: job, page: page, err: err, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
			}
		}
	}
	if c.raw != nil {
		page.RawPath, err = c.raw.Save(ctx, job.url.String(), when, body)
		if err != nil {
			page.Err = err.Error()
			return result{item: job, page: page, err: err, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
		}
	}
	if !isHTML(page.ContentType) {
		return result{item: job, page: page, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
	}
	return result{item: job, page: page, body: body, when: when, host: host, delay: maxDuration(c.cfg.MinDelay, retryDelay), retries: retries}
}

func (c *Crawler) parseFetched(done result) result {
	if done.err != nil || done.page.DuplicateOf != "" || done.page.NearDuplicateOf != "" || len(done.body) == 0 || !isHTML(done.page.ContentType) || done.page.Status == http.StatusNotModified {
		return done
	}
	parseStart := time.Now()
	if c.metrics != nil {
		c.metrics.ActiveParsers.Inc()
		defer c.metrics.ActiveParsers.Dec()
	}
	defer func() {
		if c.metrics != nil {
			c.metrics.ObserveParse(time.Since(parseStart))
		}
	}()
	doc, err := Parse(done.body, done.item.url)
	if err != nil {
		done.page.Err = err.Error()
		done.err = err
		return done
	}
	done.page.Title = doc.Title
	done.page.TextLength = doc.TextLength
	done.page.LinkCount = len(doc.Links)
	done.links = doc.Links
	return done
}

func (c *Crawler) fetch(ctx context.Context, target *url.URL, headers http.Header) (*http.Response, int, time.Duration, error) {
	if c.metrics != nil {
		c.metrics.ActiveFetches.Inc()
		defer c.metrics.ActiveFetches.Dec()
	}
	var lastDelay time.Duration
	for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
		if err != nil {
			return nil, attempt, lastDelay, err
		}
		req.Header.Set("User-Agent", c.cfg.UserAgent)
		for key, values := range headers {
			for _, value := range values {
				req.Header.Add(key, value)
			}
		}
		start := time.Now()
		resp, err := c.client.Do(req)
		if c.metrics != nil {
			c.metrics.ObserveFetch(time.Since(start))
		}
		if err == nil && !retryableStatus(resp.StatusCode) {
			return resp, attempt, lastDelay, nil
		}
		if resp != nil {
			lastDelay = retryAfter(resp.Header.Get("Retry-After"))
			resp.Body.Close()
		}
		if attempt == c.cfg.MaxRetries || (err != nil && !retryableError(err)) {
			if err == nil {
				err = fmt.Errorf("fetch returned retryable status after %d attempts", attempt+1)
			}
			return nil, attempt, lastDelay, err
		}
		if lastDelay <= 0 {
			lastDelay = backoff(c.cfg.RetryBackoff, attempt)
		}
		if err := wait(ctx, lastDelay); err != nil {
			return nil, attempt, lastDelay, err
		}
	}
	return nil, c.cfg.MaxRetries, lastDelay, errors.New("fetch retries exhausted")
}

func (c *Crawler) recordOutcome(done result) {
	reason := ""
	switch {
	case errors.Is(done.err, errRobotsBlocked):
		reason = "robots"
	case errors.Is(done.err, errSSRFBlocked):
		reason = "ssrf"
	case errors.Is(done.err, errDNSFailure):
		reason = "dns"
	}
	outcome := "fetched"
	if done.err != nil {
		outcome = "failed"
	}
	c.log.Info("url processed", "url_id", urlID(done.page.URL), "url", done.page.URL, "host", done.host, "lease_id", done.item.leaseID, "outcome", outcome)
	if c.metrics != nil {
		c.metrics.RecordOutcome(done.err, reason, done.retries, done.page.DuplicateOf != "", done.page.NearDuplicateOf != "")
	}
}

func urlID(rawURL string) string {
	hash := sha256.Sum256([]byte(rawURL))
	return hex.EncodeToString(hash[:8])
}

func retryableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
}

func retryableError(err error) bool {
	return !errors.Is(err, errRobotsBlocked) && !errors.Is(err, errSSRFBlocked)
}

func backoff(base time.Duration, attempt int) time.Duration {
	if base <= 0 {
		base = time.Second
	}
	for i := 0; i < attempt; i++ {
		if base > 30*time.Second/2 {
			return 30 * time.Second
		}
		base *= 2
	}
	return base + time.Duration(rand.Int63n(int64(base/4)+1))
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func maxDuration(a, b time.Duration) time.Duration {
	if b > a {
		return b
	}
	return a
}

func isHTML(contentType string) bool {
	return contentType == "" || strings.Contains(strings.ToLower(contentType), "text/html")
}

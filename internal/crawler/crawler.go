package crawler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/abhi/hop/internal/store"
)

type Config struct {
	Concurrency int // controls how many pages can be fetched at once. that many number of GORs launched. later this can be changed or add more worker pods
	MaxPages    int
	MaxDepth    int
	MinDelay    time.Duration
	Timeout     time.Duration
	MaxBody     int64
	UserAgent   string
}

type Stats struct {
	Fetched    int
	Failed     int
	Discovered int
}

type item struct {
	url   *url.URL
	depth int
	seq   uint64
}

type result struct {
	item  item
	page  store.Page
	links []*url.URL
	err   error
	body  []byte
	when  time.Time
	host  string
}

type Crawler struct {
	cfg    Config
	pages  store.PageStore
	raw    *store.FileStore
	log    *slog.Logger
	client *http.Client
}

func New(cfg Config, pages store.PageStore, raw *store.FileStore, logger *slog.Logger) *Crawler {
	return &Crawler{
		cfg: cfg, pages: pages, raw: raw, log: logger,
		client: &http.Client{
			Timeout: cfg.Timeout,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return http.ErrUseLastResponse
				}
				return nil
			},
		},
	}
}

func (c *Crawler) Run(ctx context.Context, rawSeeds []string) (Stats, error) {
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
	when := time.Now()
	page := store.Page{URL: job.url.String(), FetchedAt: when.Unix()}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, job.url.String(), nil)
	if err != nil {
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host}
	}
	req.Header.Set("User-Agent", c.cfg.UserAgent)
	resp, err := c.client.Do(req)
	if err != nil {
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host}
	}
	defer resp.Body.Close()
	page.Status = resp.StatusCode
	page.ContentType = resp.Header.Get("Content-Type")
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.cfg.MaxBody+1))
	if err != nil {
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host}
	}
	if int64(len(body)) > c.cfg.MaxBody {
		err = errors.New("response body exceeds limit")
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host}
	}
	hash := sha256.Sum256(body)
	page.BodyHash = hex.EncodeToString(hash[:])
	if c.raw != nil {
		page.RawPath, err = c.raw.Save(ctx, job.url.String(), when, body)
		if err != nil {
			page.Err = err.Error()
			return result{item: job, page: page, err: err, when: when, host: host}
		}
	}
	if !isHTML(page.ContentType) {
		return result{item: job, page: page, when: when, host: host}
	}
	doc, err := Parse(body, job.url)
	if err != nil {
		page.Err = err.Error()
		return result{item: job, page: page, err: err, when: when, host: host}
	}
	page.Title = doc.Title
	page.TextLength = doc.TextLength
	page.LinkCount = len(doc.Links)
	return result{item: job, page: page, links: doc.Links, when: when, host: host}
}

func isHTML(contentType string) bool {
	return contentType == "" || strings.Contains(strings.ToLower(contentType), "text/html")
}

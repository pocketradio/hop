package crawler

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/abhi/hop/internal/frontier"
	"github.com/abhi/hop/internal/runctx"
)

func (c *Crawler) RunWithFrontier(ctx context.Context, f *frontier.Frontier, rawSeeds []string) (Stats, error) {
	return c.RunWithAdmission(ctx, f, f, rawSeeds)
}

type URLAdmission interface {
	Enqueue(context.Context, string, int) (bool, error)
}

func (c *Crawler) RunWithAdmission(ctx context.Context, f *frontier.Frontier, admission URLAdmission, rawSeeds []string) (Stats, error) {
	ctx = runctx.WithID(ctx, c.cfg.RunID)
	stats := Stats{}
	for _, raw := range rawSeeds {
		u, err := Normalize(raw, nil)
		if err != nil {
			return stats, fmt.Errorf("normalize seed %q: %w", raw, err)
		}
		added, err := admission.Enqueue(ctx, u.String(), 0)
		if err != nil {
			return stats, err
		}
		if added {
			stats.Discovered++
			if c.metrics != nil {
				c.metrics.Discovered.Inc()
			}
		}
	}

	if _, err := f.RecoverExpired(ctx); err != nil {
		return stats, err
	}
	recoveryEvery := c.cfg.LeaseRecoveryInterval
	if recoveryEvery <= 0 {
		recoveryEvery = 5 * time.Second
	}
	lastRecovery := time.Now()
	results := make(chan result, c.cfg.Concurrency)
	active := 0
	processed := 0
	for c.cfg.KeepAlive || processed < c.cfg.MaxPages || active > 0 {
		if time.Since(lastRecovery) >= recoveryEvery {
			if _, err := f.RecoverExpired(ctx); err != nil {
				return stats, err
			}
			lastRecovery = time.Now()
		}
		for active < c.cfg.Concurrency && (c.cfg.KeepAlive || processed+active < c.cfg.MaxPages) {
			job, ok, err := f.Lease(ctx)
			if err != nil {
				return stats, err
			}
			if !ok {
				break
			}
			u, err := url.Parse(job.URL)
			if err != nil {
				return stats, err
			}
			jobURL := u
			jobDepth := job.Depth
			jobHost := job.Host
			leaseID := job.Item
			active++
			go func() {
				results <- c.process(ctx, item{url: jobURL, depth: jobDepth, leaseID: leaseID}, jobHost)
			}()
		}

		if active == 0 {
			hasWork, err := f.HasWork(ctx)
			if err != nil {
				return stats, err
			}
			if !hasWork {
				// Redis is rebuildable; reconcile durable queued URLs before
				// treating an empty local frontier as crawl completion.
				rebuilt, err := f.Rebuild(ctx, c.cfg.MaxPages)
				if err != nil {
					return stats, err
				}
				if rebuilt > 0 {
					continue
				}
				if c.cfg.WaitForWork <= 0 {
					break
				}
				if err := wait(ctx, c.cfg.WaitForWork); err != nil {
					return stats, err
				}
				// A local frontier can be empty while another worker is still
				// publishing links. Re-check after the drain grace period before
				// ending a finite crawl.
				hasWork, err = f.HasWork(ctx)
				if err != nil {
					return stats, err
				}
				if !hasWork && !c.cfg.KeepAlive {
					break
				}
				continue
			}
			time.Sleep(25 * time.Millisecond)
			continue
		}

		select {
		case <-ctx.Done():
			return stats, ctx.Err()
		case done := <-results:
			active--
			processed++
			if err := c.pages.SavePage(ctx, done.page); err != nil {
				return stats, err
			}
			if err := f.Ack(ctx, frontier.Job{URL: done.page.URL, Host: done.host, Item: done.item.leaseID}, done.err == nil, done.delay); err != nil {
				return stats, err
			}
			c.recordOutcome(done)
			if c.metrics != nil {
				ready, inflight, err := f.Snapshot(ctx)
				if err != nil {
					return stats, err
				}
				c.metrics.ObserveFrontier(ready, inflight)
			}
			stats.Retries += done.retries
			if done.page.DuplicateOf != "" {
				stats.Duplicates++
			}
			if done.page.NearDuplicateOf != "" {
				stats.NearDuplicates++
			}
			if done.err != nil {
				stats.Failed++
				if errors.Is(done.err, errRobotsBlocked) {
					stats.RobotsBlocked++
				}
				if errors.Is(done.err, errSSRFBlocked) {
					stats.SSRFBlocked++
				}
				if errors.Is(done.err, errDNSFailure) {
					stats.DNSFailures++
				}
				c.log.Warn("fetch failed", "url", done.page.URL, "error", done.err)
				continue
			}
			stats.Fetched++
			for _, link := range done.links {
				if done.item.depth+1 > c.cfg.MaxDepth || stats.Discovered >= c.cfg.MaxPages {
					break
				}
				added, err := admission.Enqueue(ctx, link.String(), done.item.depth+1)
				if err != nil {
					return stats, err
				}
				if added {
					stats.Discovered++
					if c.metrics != nil {
						c.metrics.Discovered.Inc()
					}
				}
			}
		}
	}
	return stats, nil
}

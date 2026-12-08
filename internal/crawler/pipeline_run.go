package crawler

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/abhi/hop/internal/frontier"
	"github.com/abhi/hop/internal/pipeline"
	"github.com/abhi/hop/internal/runctx"
)

type pipelineResult struct {
	result   result
	complete chan error
}

type fetchEvent struct {
	result    result
	published bool
	err       error
}

type deliveryState struct {
	done chan error
}

func (c *Crawler) RunWithPipeline(ctx context.Context, f *frontier.Frontier, admission URLAdmission, stream *pipeline.JetStream, durable string, rawSeeds []string) (Stats, error) {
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

	fetchConcurrency := c.cfg.Concurrency
	if fetchConcurrency < 1 {
		fetchConcurrency = 1
	}
	parserConcurrency := c.cfg.ParserConcurrency
	if parserConcurrency < 1 {
		parserConcurrency = fetchConcurrency
	}
	queueCapacity := c.cfg.FetchQueueCapacity
	if queueCapacity < fetchConcurrency+parserConcurrency {
		queueCapacity = fetchConcurrency + parserConcurrency
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	parsed := make(chan pipelineResult, parserConcurrency)
	consumerErr := make(chan error, 1)
	completed := sync.Map{}
	go func() {
		err := stream.Consume(runCtx, durable, parserConcurrency, func(ctx context.Context, message pipeline.FetchResult) (err error) {
			key := deliveryKey(message.URL, message.LeaseID)
			state := &deliveryState{done: make(chan error, 1)}
			if existing, loaded := completed.LoadOrStore(key, state); loaded {
				return <-existing.(*deliveryState).done
			}
			defer func() {
				state.done <- err
			}()
			defer completed.Delete(key)
			parsedResult, err := c.parseMessage(message)
			if err != nil {
				return err
			}
			completion := make(chan error, 1)
			select {
			case parsed <- pipelineResult{result: parsedResult, complete: completion}:
			case <-ctx.Done():
				return ctx.Err()
			}
			select {
			case err := <-completion:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			consumerErr <- err
		}
	}()

	fetches := make(chan fetchEvent, fetchConcurrency)
	fetching := 0
	inFlight := 0
	processed := 0
	for c.cfg.KeepAlive || processed < c.cfg.MaxPages || inFlight > 0 {
		if time.Since(lastRecovery) >= recoveryEvery {
			if _, err := f.RecoverExpired(ctx); err != nil {
				return stats, err
			}
			lastRecovery = time.Now()
		}
		for fetching < fetchConcurrency && inFlight < queueCapacity && (c.cfg.KeepAlive || processed+inFlight < c.cfg.MaxPages) {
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
			fetching++
			inFlight++
			go func(job frontier.Job, target *url.URL) {
				fetched := c.fetchPage(runCtx, item{url: target, depth: job.Depth, leaseID: job.Item}, job.Host)
				event := fetchEvent{result: fetched, published: true}
				message := c.fetchMessage(fetched)
				if err := stream.Publish(runCtx, message); err != nil {
					event.published = false
					event.err = err
				}
				fetches <- event
			}(job, u)
		}

		if fetching == 0 && inFlight == 0 {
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
				if err := wait(runCtx, c.cfg.WaitForWork); err != nil {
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
		case err := <-consumerErr:
			return stats, err
		case event := <-fetches:
			fetching--
			if c.metrics != nil {
				ready, inflight, err := f.Snapshot(ctx)
				if err != nil {
					return stats, err
				}
				c.metrics.ObserveFrontier(ready, inflight)
			}
			if !event.published {
				if err := c.finishPipelineResult(ctx, f, admission, event.result, &stats); err != nil {
					return stats, err
				}
				inFlight--
				processed++
			}
		case parsedResult := <-parsed:
			if err := c.finishPipelineResult(ctx, f, admission, parsedResult.result, &stats); err != nil {
				parsedResult.complete <- err
				return stats, err
			}
			parsedResult.complete <- nil
			inFlight--
			processed++
		}
	}
	return stats, nil
}

func (c *Crawler) fetchMessage(done result) pipeline.FetchResult {
	message := pipeline.FetchResult{
		RunID: c.cfg.RunID, URL: done.page.URL, Host: done.host, Depth: done.item.depth, LeaseID: done.item.leaseID,
		Page: done.page, Body: done.body, DelayNanos: done.delay.Nanoseconds(), Retries: done.retries,
	}
	if done.err != nil {
		message.Error = done.err.Error()
		switch {
		case errors.Is(done.err, errRobotsBlocked):
			message.ErrorKind = "robots"
		case errors.Is(done.err, errSSRFBlocked):
			message.ErrorKind = "ssrf"
		case errors.Is(done.err, errDNSFailure):
			message.ErrorKind = "dns"
		}
	}
	return message
}

func (c *Crawler) parseMessage(message pipeline.FetchResult) (result, error) {
	u, err := url.Parse(message.URL)
	if err != nil {
		return result{}, err
	}
	done := result{item: item{url: u, depth: message.Depth, leaseID: message.LeaseID}, page: message.Page, body: message.Body, host: message.Host, delay: time.Duration(message.DelayNanos), retries: message.Retries}
	if message.Error != "" {
		done.err = errors.New(message.Error)
		switch message.ErrorKind {
		case "robots":
			done.err = fmt.Errorf("%w: %s", errRobotsBlocked, message.Error)
		case "ssrf":
			done.err = fmt.Errorf("%w: %s", errSSRFBlocked, message.Error)
		case "dns":
			done.err = fmt.Errorf("%w: %s", errDNSFailure, message.Error)
		}
		return done, nil
	}
	return c.parseFetched(done), nil
}

func (c *Crawler) finishPipelineResult(ctx context.Context, f *frontier.Frontier, admission URLAdmission, done result, stats *Stats) error {
	if err := c.pages.SavePage(ctx, done.page); err != nil {
		return err
	}
	if err := f.Ack(ctx, frontier.Job{URL: done.page.URL, Host: done.host, Item: done.item.leaseID}, done.err == nil, done.delay); err != nil {
		return err
	}
	c.recordOutcome(done)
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
		return nil
	}
	stats.Fetched++
	for _, link := range done.links {
		if done.item.depth+1 > c.cfg.MaxDepth || stats.Discovered >= c.cfg.MaxPages {
			break
		}
		added, err := admission.Enqueue(ctx, link.String(), done.item.depth+1)
		if err != nil {
			return err
		}
		if added {
			stats.Discovered++
			if c.metrics != nil {
				c.metrics.Discovered.Inc()
			}
		}
	}
	return nil
}

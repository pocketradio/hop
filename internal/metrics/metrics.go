package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry       *prometheus.Registry
	Fetched        prometheus.Counter
	Failed         prometheus.Counter
	Discovered     prometheus.Counter
	Retries        prometheus.Counter
	RobotsBlocked  prometheus.Counter
	SSRFBlocked    prometheus.Counter
	DNSFailures    prometheus.Counter
	Duplicates     prometheus.Counter
	NearDuplicates prometheus.Counter
	ReadyURLs      prometheus.Gauge
	InflightURLs   prometheus.Gauge
	ActiveFetches  prometheus.Gauge
	ActiveParsers  prometheus.Gauge
	FetchDuration  prometheus.Histogram
	ParseDuration  prometheus.Histogram
}

var latencyBuckets = []float64{
	0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.025,
	0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

func New() *Metrics {
	registry := prometheus.NewRegistry()
	metrics := &Metrics{
		Registry:       registry,
		Fetched:        prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_pages_fetched_total", Help: "Pages successfully fetched."}),
		Failed:         prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_pages_failed_total", Help: "Pages that failed during fetch or processing."}),
		Discovered:     prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_urls_discovered_total", Help: "URLs admitted into the crawl."}),
		Retries:        prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_fetch_retries_total", Help: "Transient fetch retries."}),
		RobotsBlocked:  prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_robots_blocked_total", Help: "URLs blocked by robots.txt."}),
		SSRFBlocked:    prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_ssrf_blocked_total", Help: "Requests blocked by SSRF protection."}),
		DNSFailures:    prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_dns_failures_total", Help: "DNS failures."}),
		Duplicates:     prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_duplicate_pages_total", Help: "Exact duplicate pages."}),
		NearDuplicates: prometheus.NewCounter(prometheus.CounterOpts{Name: "hop_near_duplicate_pages_total", Help: "Near-duplicate pages."}),
		ReadyURLs:      prometheus.NewGauge(prometheus.GaugeOpts{Name: "hop_ready_urls", Help: "URLs currently ready in the frontier."}),
		InflightURLs:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "hop_inflight_urls", Help: "URLs currently leased or waiting for parsing."}),
		ActiveFetches:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "hop_active_fetches", Help: "Fetch operations currently running."}),
		ActiveParsers:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "hop_active_parsers", Help: "Parser operations currently running."}),
		FetchDuration:  prometheus.NewHistogram(prometheus.HistogramOpts{Name: "hop_fetch_duration_seconds", Help: "HTTP fetch duration.", Buckets: latencyBuckets}),
		ParseDuration:  prometheus.NewHistogram(prometheus.HistogramOpts{Name: "hop_parse_duration_seconds", Help: "HTML parse duration.", Buckets: latencyBuckets}),
	}
	registry.MustRegister(metrics.Fetched, metrics.Failed, metrics.Discovered, metrics.Retries, metrics.RobotsBlocked, metrics.SSRFBlocked, metrics.DNSFailures, metrics.Duplicates, metrics.NearDuplicates, metrics.ReadyURLs, metrics.InflightURLs, metrics.ActiveFetches, metrics.ActiveParsers, metrics.FetchDuration, metrics.ParseDuration)
	return metrics
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

func (m *Metrics) RecordOutcome(err error, reason string, retries int, duplicate, nearDuplicate bool) {
	if retries > 0 {
		m.Retries.Add(float64(retries))
	}
	if duplicate {
		m.Duplicates.Inc()
	}
	if nearDuplicate {
		m.NearDuplicates.Inc()
	}
	if err == nil {
		m.Fetched.Inc()
		return
	}
	m.Failed.Inc()
	switch reason {
	case "robots":
		m.RobotsBlocked.Inc()
	case "ssrf":
		m.SSRFBlocked.Inc()
	case "dns":
		m.DNSFailures.Inc()
	}
}

func (m *Metrics) ObserveFetch(duration time.Duration) { m.FetchDuration.Observe(duration.Seconds()) }
func (m *Metrics) ObserveParse(duration time.Duration) { m.ParseDuration.Observe(duration.Seconds()) }

func (m *Metrics) ObserveFrontier(ready, inflight int64) {
	m.ReadyURLs.Set(float64(ready))
	m.InflightURLs.Set(float64(inflight))
}

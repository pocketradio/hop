package simweb

import (
	"sync/atomic"
	"time"
)

type Config struct {
	HostCount         int
	PagesPerHost      int
	LinksPerPage      int
	Latency           time.Duration
	ErrorEvery        int
	RedirectEvery     int
	DisallowPrivate   bool
	TrapEvery         int
	UniqueContent     int
	CompleteHostLinks bool
	Domain            string
	Port              int
}

type Manifest struct {
	Hosts         int      `json:"hosts"`
	PagesPerHost  int      `json:"pages_per_host"`
	ExpectedPages []string `json:"expected_pages"`
	ExpectedCount int      `json:"expected_count"`
}

type Server struct {
	cfg      Config
	requests atomic.Int64
}

func New(cfg Config) *Server {
	if cfg.HostCount < 1 {
		cfg.HostCount = 1
	}
	if cfg.PagesPerHost < 1 {
		cfg.PagesPerHost = 1
	}
	if cfg.LinksPerPage < 1 {
		cfg.LinksPerPage = 1
	}
	if cfg.Domain == "" {
		cfg.Domain = "127.0.0.1.nip.io"
	}
	return &Server{cfg: cfg}
}

func (s *Server) Requests() int64 { return s.requests.Load() }

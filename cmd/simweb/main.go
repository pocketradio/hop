package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/abhi/hop/internal/simweb"
)

func main() {
	var (
		port              = flag.Int("port", 8080, "HTTP listen port")
		hosts             = flag.Int("hosts", 10, "virtual host count")
		pages             = flag.Int("pages-per-host", 100, "pages generated per virtual host")
		links             = flag.Int("links-per-page", 2, "forward links per page")
		latency           = flag.Duration("latency", 0, "response latency")
		errorEvery        = flag.Int("error-every", 0, "return 503 for every Nth page")
		redirectEvery     = flag.Int("redirect-every", 0, "redirect every Nth page")
		trapEvery         = flag.Int("trap-every", 0, "emit a trap link every Nth page")
		uniqueContent     = flag.Int("unique-content-bytes", 0, "deterministic page-specific content padding")
		completeHostLinks = flag.Bool("complete-host-links", false, "link the root page to every host")
		disallowPrivate   = flag.Bool("disallow-private", false, "disallow /private in robots.txt")
		domain            = flag.String("domain", "127.0.0.1.nip.io", "virtual host DNS suffix")
	)
	flag.Parse()
	server := simweb.New(simweb.Config{HostCount: *hosts, PagesPerHost: *pages, LinksPerPage: *links, Latency: *latency, ErrorEvery: *errorEvery, RedirectEvery: *redirectEvery, TrapEvery: *trapEvery, UniqueContent: *uniqueContent, CompleteHostLinks: *completeHostLinks, DisallowPrivate: *disallowPrivate, Domain: *domain, Port: *port})
	logger := slog.Default()
	logger.Info("simweb listening", "port", *port, "hosts", *hosts, "pages_per_host", *pages)
	if err := http.ListenAndServe(fmt.Sprintf(":%d", *port), server); err != nil {
		logger.Error("simweb stopped", "error", err)
	}
}

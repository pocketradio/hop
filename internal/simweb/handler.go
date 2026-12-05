package simweb

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	if s.cfg.Latency > 0 {
		timer := time.NewTimer(s.cfg.Latency)
		select {
		case <-r.Context().Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
	if r.URL.Path == "/manifest" {
		s.writeManifest(w)
		return
	}
	if r.URL.Path == "/robots.txt" {
		if s.cfg.DisallowPrivate {
			_, _ = w.Write([]byte("User-agent: *\nDisallow: /private\n"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		return
	}
	host, ok := s.hostID(r.Host)
	if !ok {
		http.NotFound(w, r)
		return
	}
	currentPage, _ := pageID(r.URL.Path)
	if s.cfg.ErrorEvery > 0 && currentPage%s.cfg.ErrorEvery == 0 {
		http.Error(w, "simulated failure", http.StatusServiceUnavailable)
		return
	}
	page, ok := pageID(r.URL.Path)
	if !ok || page >= s.cfg.PagesPerHost {
		http.NotFound(w, r)
		return
	}
	if s.cfg.RedirectEvery > 0 && page > 0 && page%s.cfg.RedirectEvery == 0 {
		http.Redirect(w, r, fmt.Sprintf("/p/%d", page-1), http.StatusTemporaryRedirect)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = fmt.Fprintf(w, "<html><head><title>host %d page %d</title></head><body>", host, page)
	for link := 1; link <= s.cfg.LinksPerPage; link++ {
		next := page + link
		if next < s.cfg.PagesPerHost {
			_, _ = fmt.Fprintf(w, `<a href="/p/%d">next-%d</a>`, next, link)
		}
	}
	if s.cfg.UniqueContent > 0 {
		content := fmt.Sprintf("port-%d-host-%03d-page-%03d ", s.cfg.Port, host, page)
		padding := s.cfg.UniqueContent / len(content)
		if padding > 0 {
			_, _ = fmt.Fprint(w, strings.Repeat(content, padding))
		}
	}
	if host+1 < s.cfg.HostCount && page+1 < s.cfg.PagesPerHost {
		_, _ = fmt.Fprintf(w, `<a href="http://h%03d.%s:%d/p/%d">next-host</a>`, host+1, s.cfg.Domain, s.cfg.Port, page+1)
	}
	if s.cfg.CompleteHostLinks && host == 0 && page == 0 {
		for nextHost := 1; nextHost < s.cfg.HostCount; nextHost++ {
			_, _ = fmt.Fprintf(w, `<a href="http://h%03d.%s:%d/p/0">host-root</a>`, nextHost, s.cfg.Domain, s.cfg.Port)
		}
	}
	if s.cfg.TrapEvery > 0 && page%s.cfg.TrapEvery == 0 {
		_, _ = fmt.Fprintf(w, `<a href="/private/%d?facet=%d">trap</a>`, page, page)
	}
	_, _ = w.Write([]byte("</body></html>"))
}

func (s *Server) writeManifest(w http.ResponseWriter) {
	manifest := Manifest{Hosts: s.cfg.HostCount, PagesPerHost: s.cfg.PagesPerHost, ExpectedCount: s.cfg.HostCount * s.cfg.PagesPerHost}
	for host := 0; host < s.cfg.HostCount; host++ {
		for page := 0; page < s.cfg.PagesPerHost; page++ {
			manifest.ExpectedPages = append(manifest.ExpectedPages, s.pageURL(host, page))
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(manifest)
}

func (s *Server) hostID(rawHost string) (int, bool) {
	host := strings.Split(rawHost, ":")[0]
	if !strings.HasPrefix(host, "h") || !strings.Contains(host, "."+s.cfg.Domain) {
		return 0, false
	}
	value := strings.TrimPrefix(host, "h")
	value = value[:strings.Index(value, ".")]
	id, err := strconv.Atoi(value)
	return id, err == nil && id >= 0 && id < s.cfg.HostCount
}

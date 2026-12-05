package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	var (
		domain      = flag.String("domain", "127.0.0.1.nip.io", "virtual host DNS suffix")
		port        = flag.Int("port", 8080, "simweb port")
		hosts       = flag.Int("hosts", 10, "virtual host count")
		pages       = flag.Int("pages-per-host", 100, "pages per host")
		concurrency = flag.Int("concurrency", 16, "request concurrency")
		commit      = flag.String("commit", "unknown", "commit identity for the report")
		output      = flag.String("output", "bench.json", "JSON report path")
	)
	flag.Parse()
	ctx := context.Background()
	client := &http.Client{Timeout: 30 * time.Second}
	jobs := make(chan string)
	var requests, failures atomic.Int64
	var workers sync.WaitGroup
	start := time.Now()
	for i := 0; i < *concurrency; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for target := range jobs {
				requests.Add(1)
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
				if err == nil {
					resp, err := client.Do(req)
					if err == nil {
						if !successfulStatus(resp.StatusCode) {
							failures.Add(1)
						}
						_, _ = io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
					}
				}
				if err != nil {
					failures.Add(1)
				}
			}
		}()
	}
	for host := 0; host < *hosts; host++ {
		for page := 0; page < *pages; page++ {
			jobs <- fmt.Sprintf("http://h%03d.%s:%d/p/%d", host, *domain, *port, page)
		}
	}
	close(jobs)
	workers.Wait()
	result := buildReport(*commit, *hosts, *pages, *concurrency, requests.Load(), failures.Load(), start)
	body, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(*output, append(body, '\n'), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("requests=%d failures=%d pages_per_second=%.2f output=%s\n", result.Requests, result.Failures, result.PagesPerSec, *output)
}

func successfulStatus(status int) bool {
	return status >= http.StatusOK && status < http.StatusMultipleChoices
}

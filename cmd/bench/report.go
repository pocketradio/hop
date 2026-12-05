package main

import (
	"runtime"
	"time"
)

type report struct {
	Commit       string        `json:"commit"`
	Hosts        int           `json:"hosts"`
	PagesPerHost int           `json:"pages_per_host"`
	Concurrency  int           `json:"concurrency"`
	Requests     int64         `json:"requests"`
	Failures     int64         `json:"failures"`
	Duration     time.Duration `json:"duration"`
	PagesPerSec  float64       `json:"pages_per_second"`
	Machine      machine       `json:"machine"`
}

type machine struct {
	OS   string `json:"os"`
	Arch string `json:"arch"`
	CPUs int    `json:"cpus"`
}

func buildReport(commit string, hosts, pages, concurrency int, requests, failures int64, start time.Time) report {
	duration := time.Since(start)
	return report{Commit: commit, Hosts: hosts, PagesPerHost: pages, Concurrency: concurrency, Requests: requests, Failures: failures, Duration: duration, PagesPerSec: float64(requests) / duration.Seconds(), Machine: machine{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU()}}
}

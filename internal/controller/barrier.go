package controller

import (
	"fmt"
	"strings"
)

type Snapshot struct {
	AdmissionClosed  bool
	WorkersStopped   bool
	PostgresQueued   int64
	PostgresLeased   int64
	RedisReady       int64
	RedisInflight    int64
	AdmissionPending int64
	FetchPending     int64
}

func (s Snapshot) Validate() error {
	var failures []string
	if !s.AdmissionClosed {
		failures = append(failures, "admission is open")
	}
	if !s.WorkersStopped {
		failures = append(failures, "workers are still running")
	}
	if s.PostgresQueued != 0 {
		failures = append(failures, fmt.Sprintf("postgres queued=%d", s.PostgresQueued))
	}
	if s.PostgresLeased != 0 {
		failures = append(failures, fmt.Sprintf("postgres leased=%d", s.PostgresLeased))
	}
	if s.RedisReady != 0 {
		failures = append(failures, fmt.Sprintf("redis ready=%d", s.RedisReady))
	}
	if s.RedisInflight != 0 {
		failures = append(failures, fmt.Sprintf("redis inflight=%d", s.RedisInflight))
	}
	if s.AdmissionPending != 0 {
		failures = append(failures, fmt.Sprintf("admission pending=%d", s.AdmissionPending))
	}
	if s.FetchPending != 0 {
		failures = append(failures, fmt.Sprintf("fetch pending=%d", s.FetchPending))
	}
	if len(failures) > 0 {
		return fmt.Errorf("completion barrier failed: %s", strings.Join(failures, "; "))
	}
	return nil
}

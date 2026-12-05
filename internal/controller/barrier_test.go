package controller

import "testing"

func TestBarrierAcceptsOnlyFullyDrainedStoppedRun(t *testing.T) {
	snapshot := Snapshot{AdmissionClosed: true, WorkersStopped: true}
	if err := snapshot.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestBarrierReportsEveryRemainingCondition(t *testing.T) {
	err := (Snapshot{PostgresQueued: 1, RedisInflight: 2, FetchPending: 3}).Validate()
	if err == nil {
		t.Fatal("expected barrier failure")
	}
	for _, want := range []string{"admission is open", "workers are still running", "postgres queued=1", "redis inflight=2", "fetch pending=3"} {
		if !contains(err.Error(), want) {
			t.Fatalf("error %q does not contain %q", err, want)
		}
	}
}

func contains(value, want string) bool {
	for i := 0; i+len(want) <= len(value); i++ {
		if value[i:i+len(want)] == want {
			return true
		}
	}
	return false
}

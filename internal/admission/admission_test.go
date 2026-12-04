package admission

import (
	"context"
	"testing"

	"github.com/abhi/hop/internal/cluster"
)

func TestRouterUsesLocalOwnerFastPath(t *testing.T) {
	local := &fakeEnqueuer{}
	routing := cluster.NewRouting("worker-a", 8, []string{"worker-a", "worker-b"})
	router := NewRouter(routing, local, nil)
	host := findHost(routing, true)
	if _, err := router.Enqueue(context.Background(), "http://"+host+"/page", 2); err != nil {
		t.Fatal(err)
	}
	if local.calls != 1 {
		t.Fatalf("local calls=%d, want 1", local.calls)
	}
}

func TestRouterRejectsRemoteAdmissionWithoutPublisher(t *testing.T) {
	local := &fakeEnqueuer{}
	routing := cluster.NewRouting("worker-a", 1, []string{"worker-a", "worker-b"})
	router := NewRouter(routing, local, nil)
	host := findHost(routing, false)
	if _, err := router.Enqueue(context.Background(), "http://"+host+"/page", 0); err == nil {
		t.Fatal("expected missing publisher error")
	}
}

func findHost(routing cluster.Routing, local bool) string {
	for i := 0; ; i++ {
		host := "host-" + string(rune('a'+i)) + ".test"
		if routing.Owns(host) == local {
			return host
		}
	}
}

type fakeEnqueuer struct{ calls int }

func (f *fakeEnqueuer) Enqueue(context.Context, string, int) (bool, error) {
	f.calls++
	return true, nil
}

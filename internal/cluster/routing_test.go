package cluster

import "testing"

func TestRoutingKeepsHostOnOneShardAndOwner(t *testing.T) {
	routing := NewRouting("worker-a", 32, []string{"worker-a", "worker-b"})
	shard := routing.Shard("example.com")
	if shard != routing.Shard("example.com") {
		t.Fatal("host moved shards between identical lookups")
	}
	if owner := routing.Owner("example.com"); owner != "worker-a" && owner != "worker-b" {
		t.Fatalf("unexpected owner %q", owner)
	}
}

func TestRendezvousOwnershipMovesOnlyPartOfShards(t *testing.T) {
	before := NewRouting("worker-a", 128, []string{"worker-a", "worker-b"})
	after := NewRouting("worker-a", 128, []string{"worker-a", "worker-b", "worker-c"})
	moved := 0
	for shard := 0; shard < 128; shard++ {
		host := "host-" + string(rune(shard))
		if before.Owner(host) != after.Owner(host) {
			moved++
		}
	}
	if moved == 0 || moved == 128 {
		t.Fatalf("moved=%d, want partial redistribution", moved)
	}
}

func TestOwnedShardsOnlyContainsLocalOwnership(t *testing.T) {
	routing := NewRouting("worker-b", 16, []string{"worker-a", "worker-b"})
	for _, shard := range routing.OwnedShards() {
		if routing.ownerForShard(shard) != "worker-b" {
			t.Fatalf("shard %d is not locally owned", shard)
		}
	}
}

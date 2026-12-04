package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"strconv"
)

type Routing struct {
	localID    string
	shardCount int
	workers    []string
}

func NewRouting(localID string, shardCount int, workers []string) Routing {
	if shardCount < 1 {
		shardCount = 1
	}
	if localID == "" {
		localID = "worker-0"
	}
	workers = append([]string(nil), workers...)
	workers = uniqueSorted(workers)
	if len(workers) == 0 {
		workers = []string{localID}
	}
	return Routing{localID: localID, shardCount: shardCount, workers: workers}
}

func (r Routing) Shard(host string) int {
	hash := sha256.Sum256([]byte(host))
	return int(binary.BigEndian.Uint64(hash[:8]) % uint64(r.shardCount))
}

func (r Routing) Owner(host string) string {
	shard := r.Shard(host)
	owner := r.workers[0]
	best := rendezvousScore(owner, shard)
	for _, worker := range r.workers[1:] {
		score := rendezvousScore(worker, shard)
		if score > best {
			owner, best = worker, score
		}
	}
	return owner
}

func (r Routing) Owns(host string) bool { return r.Owner(host) == r.localID }

func (r Routing) OwnedShards() []int {
	shards := make([]int, 0, r.shardCount)
	for shard := 0; shard < r.shardCount; shard++ {
		if r.ownerForShard(shard) == r.localID {
			shards = append(shards, shard)
		}
	}
	return shards
}

func (r Routing) ownerForShard(shard int) string {
	owner := r.workers[0]
	best := rendezvousScore(owner, shard)
	for _, worker := range r.workers[1:] {
		score := rendezvousScore(worker, shard)
		if score > best {
			owner, best = worker, score
		}
	}
	return owner
}

func rendezvousScore(worker string, shard int) uint64 {
	hash := sha256.Sum256([]byte(worker + ":" + strconv.Itoa(shard)))
	return binary.BigEndian.Uint64(hash[:8])
}

func uniqueSorted(values []string) []string {
	sort.Strings(values)
	result := values[:0]
	for _, value := range values {
		if value != "" && (len(result) == 0 || result[len(result)-1] != value) {
			result = append(result, value)
		}
	}
	return result
}

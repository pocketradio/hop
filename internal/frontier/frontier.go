package frontier

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/abhi/hop/internal/store"
	"github.com/redis/go-redis/v9"
)

var ErrRejected = errors.New("URL rejected by frontier policy")

type Config struct {
	Prefix             string
	QueueCapacity      int
	LeaseTTL           time.Duration
	MaxURLLength       int
	MaxDepth           int
	MaxPathSegments    int
	MaxQueryParameters int
	MaxRepeatedSegment int
	MaxPagesPerHost    int
	MaxPagesPerPattern int
	Shard              func(string) int
	OwnedShards        []int
}

type Job struct {
	URL   string
	Depth int
	Host  string
	Item  string
}

type Frontier struct {
	redis *redis.Client
	urls  store.URLStore
	cfg   Config
}

var digits = regexp.MustCompile(`[0-9]+`)

var budgetScript = redis.NewScript(`
local host_count = redis.call('INCR', KEYS[1])
local pattern_count = redis.call('INCR', KEYS[2])
if host_count > tonumber(ARGV[1]) or pattern_count > tonumber(ARGV[2]) then
  redis.call('DECR', KEYS[1])
  redis.call('DECR', KEYS[2])
  return 0
end
return 1
`)

var enqueueScript = redis.NewScript(`
local queue = KEYS[1]
local ready = KEYS[2]
if redis.call('ZCARD', queue) >= tonumber(ARGV[1]) then
  return 0
end
redis.call('ZADD', queue, ARGV[2], ARGV[3])
redis.call('ZADD', ready, 'NX', ARGV[4], ARGV[5])
return 1
`)

var leaseScript = redis.NewScript(`
local shard_count = #KEYS / 2
for shard = 1, shard_count do
	local ready = KEYS[shard]
	local inflight = KEYS[shard_count + shard]
	local host = redis.call('ZRANGEBYSCORE', ready, '-inf', ARGV[1], 'LIMIT', 0, 1)[1]
	if host then
		local item = redis.call('ZPOPMIN', ARGV[3] .. host)
		if #item == 0 then
		redis.call('ZREM', ready, host)
		else
    local expiry = tonumber(ARGV[1]) + tonumber(ARGV[2])
		redis.call('ZADD', ready, expiry, host)
		redis.call('ZADD', inflight, expiry, host .. string.char(0) .. item[1])
    return {host, item[1], expiry}
		end
  end
end
return nil
`)

var ackScript = redis.NewScript(`
redis.call('ZREM', KEYS[1], ARGV[1])
if redis.call('ZCARD', KEYS[3]) > 0 then
  redis.call('ZADD', KEYS[2], ARGV[2], ARGV[3])
else
  redis.call('ZREM', KEYS[2], ARGV[3])
end
return 1
`)

var recoverScript = redis.NewScript(`
local members = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 100)
for _, member in ipairs(members) do
  local split = string.find(member, string.char(0), 1, true)
  if split then
    local host = string.sub(member, 1, split - 1)
    local item = string.sub(member, split + 1)
    local depth = tonumber(string.match(item, '^(%d+)|')) or 0
    redis.call('ZREM', KEYS[1], member)
    redis.call('ZADD', ARGV[2] .. host, depth * 10, item)
		redis.call('ZADD', KEYS[2], 'NX', ARGV[1], host)
  end
end
return #members
`)

func New(client *redis.Client, urls store.URLStore, cfg Config) *Frontier {
	if cfg.Prefix == "" {
		cfg.Prefix = "hop"
	}
	return &Frontier{redis: client, urls: urls, cfg: cfg}
}

func (f *Frontier) Enqueue(ctx context.Context, rawURL string, depth int) (bool, error) {
	u, pattern, err := validate(rawURL, depth, f.cfg)
	if err != nil {
		return false, nil
	}
	record := store.URLRecord{URL: u.String(), Depth: depth, Host: u.Host}
	newRecord, err := f.urls.RecordURL(ctx, record)
	if err != nil {
		return false, err
	}
	if !newRecord {
		// A worker can crash after the durable insert but before Redis enqueue.
		// Reconstruct that lost frontier entry when the durable record is still
		// queued; fetched/failed records remain idempotent no-ops.
		status, err := f.urls.URLStatus(ctx, record.URL)
		if err != nil {
			return false, err
		}
		if status != "queued" {
			return false, nil
		}
	}

	if newRecord {
		seen, err := f.redis.Do(ctx, "BF.ADD", f.key("seen"), record.URL).Bool()
		if err != nil {
			return false, fmt.Errorf("bloom add: %w", err)
		}
		if !seen {
			return false, nil
		}
		allowed, err := budgetScript.Run(ctx, f.redis, []string{
			f.key("hostcount", record.Host),
			f.key("patterncount", record.Host, patternKey(pattern)),
		}, f.cfg.MaxPagesPerHost, f.cfg.MaxPagesPerPattern).Int()
		if err != nil {
			return false, fmt.Errorf("check URL budget: %w", err)
		}
		if allowed == 0 {
			_ = f.urls.MarkURL(ctx, record.URL, "dropped")
			return false, nil
		}
	}

	item := fmt.Sprintf("%d|%s", depth, record.URL)
	shard := f.shard(record.Host)
	enqueued, err := enqueueScript.Run(ctx, f.redis, []string{
		f.key("hostq", record.Host), f.readyKey(shard),
	}, f.cfg.QueueCapacity, depth*10, item, unixMilli(time.Now()), record.Host).Int()
	if err != nil {
		return false, fmt.Errorf("enqueue URL: %w", err)
	}
	if enqueued == 0 {
		if err := f.urls.SavePendingURL(ctx, record); err != nil {
			return false, err
		}
	}
	// Re-enqueuing an already durable queued URL repairs Redis state, but it
	// is not a new discovery. Callers use the boolean to account for their
	// discovery budget; counting repairs there can stop a crawl before all
	// unique URLs are admitted.
	return newRecord, nil
}

func (f *Frontier) EnqueueRecrawl(ctx context.Context, rawURL string, depth int) (bool, error) {
	u, _, err := validate(rawURL, depth, f.cfg)
	if err != nil {
		return false, nil
	}
	record := store.URLRecord{URL: u.String(), Depth: depth, Host: u.Host}
	newRecord, err := f.urls.RecordURL(ctx, record)
	if err != nil {
		return false, err
	}
	if !newRecord {
		if err := f.urls.MarkURL(ctx, record.URL, "queued"); err != nil {
			return false, err
		}
	}
	item := fmt.Sprintf("%d|%s", depth, record.URL)
	shard := f.shard(record.Host)
	enqueued, err := enqueueScript.Run(ctx, f.redis, []string{
		f.key("hostq", record.Host), f.readyKey(shard),
	}, f.cfg.QueueCapacity, depth*10, item, unixMilli(time.Now()), record.Host).Int()
	if err != nil {
		return false, fmt.Errorf("enqueue recrawl: %w", err)
	}
	if enqueued == 0 {
		if err := f.urls.SavePendingURL(ctx, record); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (f *Frontier) RequeueDueRecrawls(ctx context.Context, limit int) (int, error) {
	recrawls, ok := f.urls.(store.RecrawlStore)
	if !ok {
		return 0, errors.New("URL store does not support recrawls")
	}
	records, err := recrawls.TakeDueRecrawls(ctx, limit)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, record := range records {
		added, err := f.EnqueueRecrawl(ctx, record.URL, record.Depth)
		if err != nil {
			return count, err
		}
		if added {
			count++
		}
	}
	return count, nil
}

func (f *Frontier) Lease(ctx context.Context) (Job, bool, error) {
	shards := f.ownedShards()
	keys := make([]string, 0, len(shards)*2)
	for _, shard := range shards {
		keys = append(keys, f.readyKey(shard))
	}
	for _, shard := range shards {
		keys = append(keys, f.inflightKey(shard))
	}
	if len(keys) == 0 {
		return Job{}, false, nil
	}
	values, err := leaseScript.Run(ctx, f.redis, keys, unixMilli(time.Now()), f.cfg.LeaseTTL.Milliseconds(), f.key("hostq")+":").Result()
	if err == redis.Nil {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, fmt.Errorf("lease URL: %w", err)
	}
	parts, ok := values.([]interface{})
	if !ok || len(parts) != 3 {
		return Job{}, false, errors.New("invalid lease response")
	}
	host, ok1 := parts[0].(string)
	item, ok2 := parts[1].(string)
	if !ok1 || !ok2 {
		return Job{}, false, errors.New("invalid lease values")
	}
	depth, rawURL, ok := splitItem(item)
	if !ok {
		return Job{}, false, errors.New("invalid leased item")
	}
	job := Job{URL: rawURL, Depth: depth, Host: host, Item: item}
	if err := f.urls.MarkURL(ctx, rawURL, "leased"); err != nil {
		return Job{}, false, err
	}
	return job, true, nil
}

func (f *Frontier) Ack(ctx context.Context, job Job, success bool, delay time.Duration) error {
	leaseMember := job.Host + string(rune(0)) + job.Item
	shard := f.shard(job.Host)
	if _, err := ackScript.Run(ctx, f.redis, []string{f.inflightKey(shard), f.readyKey(shard), f.key("hostq", job.Host)}, leaseMember, unixMilli(time.Now().Add(delay)), job.Host).Result(); err != nil {
		return fmt.Errorf("ack URL: %w", err)
	}
	status := "failed"
	if success {
		status = "fetched"
	}
	return f.urls.MarkURL(ctx, job.URL, status)
}

func (f *Frontier) RecoverExpired(ctx context.Context) (int, error) {
	total := 0
	for _, shard := range f.ownedShards() {
		members, err := f.redis.ZRangeByScore(ctx, f.inflightKey(shard), &redis.ZRangeBy{Min: "-inf", Max: fmt.Sprint(unixMilli(time.Now()))}).Result()
		if err != nil {
			return total, fmt.Errorf("list expired leases: %w", err)
		}
		count, err := recoverScript.Run(ctx, f.redis, []string{f.inflightKey(shard), f.readyKey(shard)}, unixMilli(time.Now()), f.key("hostq")+":").Int()
		if err != nil {
			return total, fmt.Errorf("recover leases: %w", err)
		}
		for _, member := range members {
			if _, rawURL, ok := splitLease(member); ok {
				if err := f.urls.MarkURL(ctx, rawURL, "queued"); err != nil {
					return total, err
				}
			}
		}
		total += count
	}
	return total, nil
}

func (f *Frontier) RefillHost(ctx context.Context, host string, limit int) (int, error) {
	if limit < 1 {
		return 0, nil
	}
	queueSize, err := f.redis.ZCard(ctx, f.key("hostq", host)).Result()
	if err != nil {
		return 0, fmt.Errorf("check host queue size: %w", err)
	}
	available := f.cfg.QueueCapacity - int(queueSize)
	if available < 1 {
		return 0, nil
	}
	if limit > available {
		limit = available
	}
	records, err := f.urls.TakePendingURLs(ctx, host, limit)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, record := range records {
		item := fmt.Sprintf("%d|%s", record.Depth, record.URL)
		added, err := enqueueScript.Run(ctx, f.redis, []string{f.key("hostq", host), f.readyKey(f.shard(host))}, f.cfg.QueueCapacity, record.Depth*10, item, unixMilli(time.Now()), host).Int()
		if err != nil {
			return count, err
		}
		count += added
	}
	return count, nil
}

func (f *Frontier) Rebuild(ctx context.Context, limit int) (int, error) {
	records, err := f.urls.QueuedURLs(ctx, limit)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, record := range records {
		if !f.owns(record.Host) {
			continue
		}
		item := fmt.Sprintf("%d|%s", record.Depth, record.URL)
		added, err := enqueueScript.Run(ctx, f.redis, []string{f.key("hostq", record.Host), f.readyKey(f.shard(record.Host))}, f.cfg.QueueCapacity, record.Depth*10, item, unixMilli(time.Now()), record.Host).Int()
		if err != nil {
			return count, err
		}
		count += added
	}
	return count, nil
}

func (f *Frontier) HasWork(ctx context.Context) (bool, error) {
	for _, shard := range f.ownedShards() {
		count, err := f.redis.ZCard(ctx, f.readyKey(shard)).Result()
		if err != nil {
			return false, err
		}
		if count > 0 {
			return true, nil
		}
	}
	return false, nil
}

func (f *Frontier) Snapshot(ctx context.Context) (ready, inflight int64, err error) {
	for _, shard := range f.ownedShards() {
		count, e := f.redis.ZCard(ctx, f.readyKey(shard)).Result()
		if e != nil {
			return 0, 0, e
		}
		ready += count
		count, e = f.redis.ZCard(ctx, f.inflightKey(shard)).Result()
		if e != nil {
			return 0, 0, e
		}
		inflight += count
	}
	return ready, inflight, nil
}

func validate(rawURL string, depth int, cfg Config) (*url.URL, string, error) {
	if len(rawURL) > cfg.MaxURLLength || depth > cfg.MaxDepth {
		return nil, "", ErrRejected
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil, "", ErrRejected
	}
	segments := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(segments) == 1 && segments[0] == "" {
		segments = nil
	}
	if len(segments) > cfg.MaxPathSegments || len(u.Query()) > cfg.MaxQueryParameters {
		return nil, "", ErrRejected
	}
	counts := make(map[string]int)
	for _, segment := range segments {
		counts[segment]++
		if counts[segment] > cfg.MaxRepeatedSegment {
			return nil, "", ErrRejected
		}
	}
	return u, patternSignature(u), nil
}

func patternSignature(u *url.URL) string {
	path := digits.ReplaceAllString(u.Path, "#")
	query := digits.ReplaceAllString(u.RawQuery, "#")
	return path + "?" + query
}

func patternKey(pattern string) string {
	hash := sha256.Sum256([]byte(pattern))
	return hex.EncodeToString(hash[:])
}

func splitItem(item string) (int, string, bool) {
	separator := strings.IndexByte(item, '|')
	if separator < 1 || separator == len(item)-1 {
		return 0, "", false
	}
	var depth int
	if _, err := fmt.Sscanf(item[:separator], "%d", &depth); err != nil {
		return 0, "", false
	}
	return depth, item[separator+1:], true
}

func splitLease(member string) (string, string, bool) {
	separator := strings.IndexByte(member, 0)
	if separator < 1 || separator == len(member)-1 {
		return "", "", false
	}
	_, rawURL, ok := splitItem(member[separator+1:])
	return member[:separator], rawURL, ok
}

func (f *Frontier) key(parts ...string) string {
	return f.cfg.Prefix + ":" + strings.Join(parts, ":")
}

func (f *Frontier) shard(host string) int {
	if f.cfg.Shard == nil {
		return 0
	}
	return f.cfg.Shard(host)
}

func (f *Frontier) ownedShards() []int {
	if f.cfg.OwnedShards == nil {
		return []int{0}
	}
	return f.cfg.OwnedShards
}

func (f *Frontier) owns(host string) bool {
	shard := f.shard(host)
	for _, owned := range f.ownedShards() {
		if owned == shard {
			return true
		}
	}
	return false
}

func (f *Frontier) readyKey(shard int) string    { return f.key("ready", fmt.Sprint(shard)) }
func (f *Frontier) inflightKey(shard int) string { return f.key("inflight", fmt.Sprint(shard)) }

func unixMilli(t time.Time) int64 { return t.UnixMilli() }

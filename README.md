# Hop

Hop is a distributed HTML crawler written in Go. It coordinates multiple
workers while keeping scheduling state durable, host-aware, and recoverable.

## Architecture

![Hop distributed architecture](architecture.png)

Each worker is a real peer: hostnames are assigned to workers through
rendezvous-hashed shards, so the same host is fetched by one owner at a time.
Redis is shared by every worker and provides atomic Lua-backed frontier queues,
leases, cooldowns, deduplication, and spillover. NATS JetStream carries work
between pods and makes delivery durable; PostgreSQL remains the source of
durable URL and page records. The result is horizontally scalable fetching
with per-host politeness instead of a single coordinator bottleneck.

Workers enforce robots.txt checks, bounded fetches, retry backoff, DNS caching,
and SSRF protection. At-least-once delivery is made safe with idempotent
writes, exact lease-token propagation, lease recovery, and duplicate-delivery
coordination.

## Run locally

Start the dependencies:

```bash
docker compose up -d
```

Run a crawl:

```bash
go run ./cmd/hop \
  -postgres-dsn "postgres://hop:hop@localhost:5432/hop?sslmode=disable" \
  -redis-addr localhost:6379 \
  -seed https://example.com
```

For distributed validation, deploy the included manifests to a local kind
cluster with PostgreSQL, Redis Stack, NATS JetStream, Hop workers, and the
deterministic simulator.

## Validation

```bash
go test ./...
go test -race ./...
go vet ./...
```

The GitHub Actions workflow runs the same checks on pushes and pull requests.

## Benchmark

The local kind benchmark used 100 virtual hosts with 20 pages each: 2,000
expected pages on a three-node cluster.

| Workers | Runtime | Throughput | Result |
| ---: | ---: | ---: | --- |
| 2 | 86.3 s | 23.2 pages/s | 2,000/2,000, zero errors |
| 4 | 82.6 s | 24.2 pages/s | 2,000/2,000, zero errors |
| 8 | 89.4 s | 22.4 pages/s | 2,000/2,000, zero errors |

Every accepted run ended with zero queued URLs, zero leased URLs, and 2,000
durable page rows. Full run details are in
[`distributed-benchmark-report.md`](distributed-benchmark-report.md).

### Latency measurements

Three accepted repetitions were run at each worker tier. The table reports
median fetch and parse component percentiles across those repetitions, with
histograms aggregated across the worker pods.

| Workers | Fetch p95 | Fetch p99 | Parse p95 | Parse p99 |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 0.498 ms | 0.906 ms | 0.095 ms | 0.099 ms |
| 4 | 0.630 ms | 0.961 ms | 0.096 ms | 0.100 ms |
| 8 | 0.936 ms | 1.773 ms | 0.097 ms | 0.231 ms |



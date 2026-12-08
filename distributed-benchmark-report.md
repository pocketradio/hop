# Distributed benchmark report

This report records the local kind benchmark for Hop. The raw artifacts remain
under `evidence/runs/`.

## Scope

- Three-node kind cluster.
- 100 virtual hosts with 20 pages per host: 2,000 expected URLs.
- PostgreSQL for durable URL and page state.
- Redis Stack for the rebuildable frontier, leases, cooldowns, and dedupe.
- NATS JetStream for cross-worker admission and fetch/parse delivery.
- One simulator deployment with complete links from the seed to every host.
- One accepted run at each worker tier.

The benchmark used the local working tree containing the fixes. It was not a
production or cloud-capacity test.

## Accepted runs

| Workers / pods | Run | Expected | Fetched | Persisted | Errors | Runtime | Throughput | Queued / leased |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 / 1 | `kind-run-1-20261206-150338-1` | 2,000 | 2,000 | 2,000 | 0 | 108.6 s | 18.4 pages/s | 0 / 0 |
| 2 / 2 | `kind-run-2-20261206-150944-1` | 2,000 | 2,000 | 2,000 | 0 | 86.3 s | 23.2 pages/s | 0 / 0 |
| 4 / 4 | `kind-run-4-20261206-151118-1` | 2,000 | 2,000 | 2,000 | 0 | 82.6 s | 24.2 pages/s | 0 / 0 |
| 8 / 8 | `kind-run-8-20261206-151247-1` | 2,000 | 2,000 | 2,000 | 0 | 89.4 s | 22.4 pages/s | 0 / 0 |

For every accepted run, PostgreSQL reported 2,000 current page rows and
2,000 fetched URLs. Redis and the durable URL ledger ended with no queued or
leased work. The run-specific worker logs showed no unexplained errors or
cross-worker overlap in the multi-worker runs.

## What was hardened

The benchmark exposed and closed several correctness issues:

- Redis frontier ownership is enforced at the atomic lease boundary by shard.
- PostgreSQL page writes are idempotent for redelivery.
- The exact lease token is carried through fetch, parse, persistence, and ack.
- Expired leases are periodically recovered.
- Duplicate fetch deliveries wait for the original completion before acking.
- Durable queued URLs can rebuild missing Redis state without consuming the
  discovery budget a second time.
- Redis, NATS, and PostgreSQL state is scoped by crawl run.
- The local NATS deployment uses one stable JetStream instance for this test.

## Verification

The following checks passed after the fixes:

```text
go test ./...
go vet ./...
go test -race ./...
```

The accepted matrix was a clean-path benchmark. It did not measure p95/p99
request latency, CPU or memory efficiency, multi-repetition confidence, or
production cloud capacity. Chaos and worker-loss evidence exists separately
in the local run archive and is not included in the headline throughput claim.


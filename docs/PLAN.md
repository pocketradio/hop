# Hop Distributed Web Crawler Plan

This plan defines a resume-grade distributed web crawler built in Go. The project will be developed locally first, measured against a deterministic simulated web, and implemented phase by phase with tests and operational evidence for every phase.

## In scope

- A polite crawler for HTTP and HTTPS HTML pages.
- URL normalization, discovery deduplication, crawler-trap controls, and bounded recrawling.
- Host-aware scheduling with Redis, per-host politeness, leases, and crash recovery.
- Multiple identical worker processes or Kubernetes pods with host-based shard ownership.
- NATS JetStream for durable cross-worker URL admission and fetch-to-parse delivery.
- PostgreSQL as the durable URL ledger, with fetch metadata, pending URL spillover, crawl history, and Redis rebuild support.
- Raw page storage can begin on local disk; MinIO/S3-compatible storage is deferred until the storage and scale phases.
- Prometheus metrics, Grafana dashboards, structured logs, and pprof profiling.
- Docker Compose for local development and kind for local Kubernetes validation.
- A configurable simulated web for repeatable correctness, load, and chaos tests.
- A README with architecture, tradeoffs, reproducible commands, benchmark results, and resume-ready metrics.

## Boundaries

- The first crawler handles HTML pages and links. It does not execute JavaScript, submit forms, crawl authenticated areas, or download large binary media.
- The main scale claim will come from the local simulated web. Real-web tests will be small, identifiable, permission-aware, and polite.
- Phase 1 supports one active crawl job. Multiple independent jobs are a later isolation and scheduling feature; they are not required for the crawler to be distributed.
- AWS is optional and is not required for the core implementation or benchmark evidence.
- Nginx or an ingress controller is optional for the human-facing API and dashboards; it is not part of the outbound crawl path.
- The implementation should prefer the smallest component set that proves the design. Each component needs a measured reason to exist.

## Design principles

- Keep worker pods stateless. PostgreSQL is the durable URL and crawl record; Redis is the rebuildable hot frontier; JetStream provides durable message delivery.
- Keep the first release focused on one crawl job while still distributing that job across multiple workers or pods.
- Prefer at-least-once processing with idempotent writes over fragile exactly-once coordination.
- Keep responsibilities narrow: admission, frontier scheduling, fetching, parsing, persistence, and metrics have clear interfaces.
- Put correctness in shared atomic operations where races matter, especially frontier leasing and acknowledgment.
- Keep configuration explicit, bounded, and testable. Avoid hidden global state.
- Use standard Go packages and small focused dependencies. Do not add an abstraction without a current caller and a testable benefit.
- Make failure behavior visible through metrics, logs, and tests.
- Preserve readability: short functions, descriptive names, errors with context, table-driven tests, and documented invariants.
- Treat `README.md` as user-owned. Do not create, edit, reformat, or update it unless the user explicitly asks for a README change.
- Keep implementation style natural and project-consistent: concise, idiomatic, practical, and free of generic generated boilerplate or unnecessary commentary.

## Proposed architecture

```text
API or seed file
      |
      v
URL admission -> normalize -> trap checks -> owner shard
                                      |
                         local enqueue or NATS JetStream
                                      |
                                      v
Redis frontier: per-host queues, ready hosts, inflight leases, stats
                                      |
                                      v
worker lease -> robots.txt -> DNS/SSRF checks -> HTTP fetch
                                      |
                                      v
NATS JetStream -> parser -> content dedup -> PostgreSQL + local raw storage
                                      |
                                      v
                         discovered links return to admission
```

### Runtime components

- `hop-api`: accepts seeds and exposes crawl control and status. It must not contain crawler scheduling logic.
- `hop-worker`: runs admission consumers, frontier workers, fetchers, parsers, persistence, and metrics in one binary with explicit internal services. The binary may later split roles if measurements justify it.
- Redis: hot frontier state, Bloom filters, robots cache, host stats, budgets, and atomic Lua scripts.
- NATS JetStream: durable URL routing by shard and fetch-to-parse messages with acknowledgment and redelivery.
- PostgreSQL: source of truth for discovered URLs, fetch attempts, page metadata, pending frontier overflow, and recrawl schedules.
- MinIO: later S3-compatible storage for raw responses and batched archive objects; it is not required for the first crawler phases.
- `simweb`: deterministic fake web with virtual hosts, known graph structure, configurable failures, robots rules, and traps.
- Prometheus/Grafana: metrics collection and dashboards.

## Delivery phases

### Phase 0 — Repository and engineering foundation

Purpose: establish a small, reliable Go project before crawler behavior exists.

Deliverables:

- Go module and supported Go version.
- `cmd/` entry points, `internal/` packages, and a minimal configuration layer.
- Structured logging, error conventions, graceful shutdown, and health endpoints.
- Make or Task commands for format, vet, test, race test, lint, and local services.
- Dockerfile and Compose skeleton only for dependencies and a health-checkable process.
- CI that runs formatting checks, unit tests, race tests, and static analysis.

Verification:

- A clean checkout builds with one documented command.
- The process starts, reports health, handles SIGTERM, and exits cleanly.
- No crawler feature is added before this baseline is green.

### Phase 1 — Single-node HTML crawler

Purpose: prove the basic crawl loop without distribution.

Deliverables:

- Seed admission and bounded in-memory frontier.
- Safe URL normalization and relative-link resolution.
- HTTP fetcher with timeouts, redirect limits, response-size limits, and content-type checks.
- HTML parser for links, title, text, canonical URL, and robots directives.
- Basic page and fetch metadata persistence in PostgreSQL.
- Local raw-page storage behind a storage interface.
- Per-host politeness in one process.
- Unit and integration tests against a small deterministic test server.

Verification:

- A known graph is crawled exactly within configured limits.
- Relative links and malformed links behave predictably.
- A slow or oversized response cannot hold a worker forever.
- Per-host request gaps are never below the configured minimum.

### Phase 2 — Redis frontier and admission controls

Purpose: replace the in-memory queue with a shared, rebuildable hot frontier backed by the durable PostgreSQL URL ledger.

Deliverables:

- Redis client with bounded timeouts and clear error handling.
- Per-host priority queues, ready-host ZSETs, inflight leases, and host-stat hashes.
- Atomic enqueue, lease, acknowledgment, and expired-lease recovery scripts.
- Bloom filter check-and-add for discovery URLs.
- URL-length, depth, path, query, repeated-segment, host-budget, and pattern-budget checks.
- PostgreSQL spillover when a host queue exceeds its Redis cap.
- Refill and Redis rebuild paths.

Verification:

- Concurrent lease callers never receive the same URL twice.
- A host never has more than the configured in-flight concurrency.
- A new enqueue cannot shorten an existing host cooldown.
- Expired work is recovered.
- A simulated calendar and facet trap stops at its configured budget.

### Phase 3 — Politeness, robots, DNS, and safe fetching

Purpose: make outbound crawling safe and respectful.

Deliverables:

- robots.txt fetch, parse, cache, expiration, redirect handling, and failure policy.
- Per-host crawl delay, adaptive delay, Retry-After handling, exponential backoff, jitter, and circuit-breaker state.
- In-process DNS cache with positive and negative entries.
- Dial-time private, loopback, link-local, and metadata-IP rejection.
- Conditional GET support for recrawls.
- Metrics for robots blocks, DNS failures, SSRF blocks, retries, backoff, and response timing.

Verification:

- Robots rules are honored before every fetch.
- 429, 503, timeout, and Retry-After cases produce the expected delay.
- DNS rebinding is rejected at connection time.
- A local test server cannot make the crawler reach private addresses.

### Phase 4 — Multi-process sharding and NATS admission

Purpose: run multiple identical workers without losing politeness or consistency.

Deliverables:

- Fixed logical shard count and deterministic host-to-shard hashing.
- Membership source suitable for local Compose first and kind later.
- Rendezvous hashing from shard to live worker identity.
- Ownership transitions with grace periods and no data movement in Redis.
- NATS JetStream subjects or consumers for shard-routed URL admission.
- Durable messages and redelivery behavior during ownership changes.
- Local enqueue fast path when the current worker owns the shard.

Verification:

- The same host always maps to the same shard.
- Adding or removing a worker moves only the expected shard fraction.
- Cross-worker links arrive at the owner and are admitted exactly through the owner path.
- Killing a worker causes its shards and leases to recover without URL loss.

### Phase 5 — Fetch and parse separation

Purpose: prevent CPU-heavy parsing from blocking network I/O.

Deliverables:

- Fetch-result message contract with bounded payload or object-storage reference.
- Durable fetch-to-parse JetStream stream and consumer acknowledgment.
- Separate fetcher and parser concurrency limits.
- Parser output contract for links, text, metadata, content hashes, and near-duplicate signals.
- Backpressure when parser capacity falls behind.

Verification:

- Parser slowdown limits memory growth and eventually reduces fetch admission.
- A parser crash causes safe redelivery.
- Fetch records and parser records remain idempotent.

### Phase 6 — Content deduplication and recrawling

Purpose: reduce duplicate processing and keep stored pages fresh.

Deliverables:

- Exact content hashing for every stored response.
- SimHash or an equally small, justified near-duplicate implementation.
- Duplicate policy: store metadata, avoid expanding duplicate pages, and expose duplicate metrics.
- Recrawl scheduler driven by PostgreSQL history and configured freshness policy.
- ETag and Last-Modified conditional requests.
- Recrawl insertion that bypasses discovery Bloom admission.

Verification:

- Exact duplicates are detected reliably.
- Near-duplicate fixtures produce stable, explainable decisions.
- Recrawls do not get blocked as already-seen discoveries.
- 304 responses avoid unnecessary parsing and storage.

### Phase 7 — Simulated web and load harness

Purpose: create repeatable scale evidence without stressing real websites.

Deliverables:

- Virtual-host routing through one local server.
- Configurable host count, page graph, latency, bandwidth, errors, robots rules, redirects, and traps.
- Ground-truth endpoint or manifest for expected pages and links.
- Load profiles for discovery, politeness, failures, parser backlog, and shard skew.
- Benchmark runner that records configuration, machine information, results, and commit identity.

Verification:

- The harness can reproduce the same workload from a clean run.
- Coverage, duplicate rate, trap rejection, and URL-loss checks compare against known truth.
- Results are stored in a form suitable for README tables and resume metrics.

### Phase 8 — Observability and profiling

Purpose: make behavior explainable and bottlenecks measurable.

Deliverables:

- Prometheus counters, gauges, and histograms for every major stage.
- Grafana dashboard for throughput, queue depth, host readiness, errors, latency, retries, and worker utilization.
- Structured logs with crawl ID, URL ID, host, shard, lease ID, and outcome where useful.
- pprof endpoints protected from public exposure.
- Trace or correlation identifiers across admission, fetch, parse, and persistence.

Verification:

- A benchmark can be understood from dashboards and logs without reading source code.
- Every dropped, retried, dead-lettered, and recovered URL has an observable reason.
- pprof identifies at least one real bottleneck during load testing.

### Phase 9 — Kubernetes and chaos validation

Purpose: prove the deployment and failure model locally.

Deliverables:

- kind multi-node cluster configuration.
- Kubernetes manifests or a small Helm chart for Hop and local dependencies.
- ConfigMaps, Secrets, health probes, resource requests, graceful termination, and disruption controls.
- Optional KEDA configuration based on frontier depth or ready-host count.
- Chaos scenarios for pod kill, node loss simulation, Redis restart, NATS restart, parser failure, and network delay.

Verification:

- Pods restart and rejoin without manual queue repair.
- Shards rebalance and leases recover.
- Backpressure and monitoring remain visible during disruption.
- Resource limits are sufficient for the published benchmark configuration.

### Phase 10 — Documentation and resume evidence

Purpose: make the project understandable and defensible.

Deliverables:

- Architecture diagram and end-to-end request flow.
- Component responsibilities and data contracts.
- Decision log covering Redis, NATS, sharding, Compose, kind, and optional cloud deployment.
- Reproducible quick start and benchmark commands.
- Failure and recovery guide.
- Dashboard screenshots and benchmark tables.
- Resume bullets using only measured values.

Verification:

- A new reader can run the project locally.
- Every resume metric maps to a reproducible test or dashboard panel.
- Known limitations and out-of-scope behavior are stated plainly.

## Cross-phase quality gates

- `gofmt`, `go vet`, unit tests, integration tests, and race tests remain green.
- New behavior has a focused test before it is used by another phase.
- No package owns unrelated responsibilities.
- Public interfaces are small and documented only where behavior is non-obvious.
- Context cancellation and timeouts are propagated through every network and storage operation.
- All queues are bounded or have an explicit spillover path.
- Every durable write has an idempotency strategy.
- Metrics distinguish accepted, fetched, parsed, stored, retried, dropped, dead-lettered, and recovered work.
- Benchmarks record the exact workload and environment.

## Collaboration and commit protocol

- Work on one approved phase at a time. Do not begin the next phase in the same implementation pass.
- Before implementation, state the phase, its acceptance criteria, and the files or boundaries expected to change.
- After implementation, run the phase-specific verification and report what passed, what remains out of scope, and what evidence was produced.
- Wait for the user to explicitly authorize the next phase.
- Never create a commit unless the user explicitly asks for a commit.
- When asked to commit, stage only the intended changes and inspect the staged diff first.
- Keep commits small and cohesive: each commit should cover one small feature, behavior, fix, or closely related file change.
- Split unrelated files or independent changes into separate commits. Do not create broad block commits when the work can be cleanly divided.
- Every commit message must be lowercase, concise, professional, and use a conventional prefix such as `feat:`, `fix:`, `chore:`, `docs:`, `test:`, `refactor:`, `perf:`, `build:`, or `ci:`.
- Use precise, varied action wording that describes the actual change; do not begin successive commit messages with the same generic verb such as `add`.
- Commit messages must not contain a coauthor line, `Co-authored-by` trailer, or any other coauthor attribution.
- Do not push, create a pull request, or rewrite history unless the user explicitly asks for that action.

## Resume evidence target

The final resume section will use real measured values in this structure:

```text
Distributed Web Crawler (Go, Redis, NATS, PostgreSQL, Docker/Kubernetes)

• Designed a host-sharded crawler with a Mercator-style URL frontier; sustained X pages/sec across N pods with near-linear scaling
• Implemented robots.txt compliance, per-host rate limiting, and caching DNS resolution, reducing DNS latency by Y%
• Reduced duplicate fetches by Z% using Bloom filters and SimHash; recorded zero URL loss during node-failure chaos tests
• Profiled the system with pprof and eliminated a measured bottleneck, improving throughput by W%
```

`X`, `Y`, `Z`, and `W` remain placeholders until benchmark evidence exists.

## First resume-grade benchmark

The first headline benchmark must report both throughput and breadth:

- Pages processed per second.
- Number of virtual hosts handled concurrently.

The benchmark report must include the worker or pod count, simulator configuration, machine specifications, crawl correctness, and failure conditions. A representative final claim will look like: `sustained X pages/sec across Y virtual hosts using N workers`, with all values measured rather than estimated.

## Plan status

All currently identified planning questions are settled. This plan is ready for whole-plan review. No crawler implementation should begin until the user explicitly approves the plan as a whole.

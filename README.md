# hop

Phase 1 is a single-node HTML crawler.

## Run locally

Start PostgreSQL:

```bash
docker compose up -d postgres
```

Run the crawler:

```bash
go run ./cmd/hop \
  -postgres-dsn "postgres://hop:hop@localhost:5432/hop?sslmode=disable" \
  -seed https://example.com
```

Phase 1 includes URL normalization, bounded concurrent fetching, per-host delay, HTML link extraction, PostgreSQL page metadata, and local raw-page storage. Redis, NATS, sharding, and Kubernetes belong to later phases.

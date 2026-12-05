package store

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"

	"github.com/abhi/hop/internal/dedupe"
	"github.com/abhi/hop/internal/runctx"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type Postgres struct {
	db *sql.DB
}

func OpenPostgres(ctx context.Context, dsn string) (*Postgres, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return &Postgres{db: db}, nil
}

func (p *Postgres) Close() error { return p.db.Close() }

func (p *Postgres) EnsureSchema(ctx context.Context) error {
	const query = `
CREATE TABLE IF NOT EXISTS pages (
    id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL DEFAULT 'legacy',
    url TEXT NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL,
    status INTEGER NOT NULL,
    content_type TEXT NOT NULL,
    etag TEXT NOT NULL DEFAULT '',
    last_modified TEXT NOT NULL DEFAULT '',
    body_hash TEXT NOT NULL,
    sim_hash TEXT NOT NULL DEFAULT '',
    duplicate_of TEXT NOT NULL DEFAULT '',
    near_duplicate_of TEXT NOT NULL DEFAULT '',
    raw_path TEXT NOT NULL,
    title TEXT NOT NULL,
    text_length INTEGER NOT NULL,
    link_count INTEGER NOT NULL,
    error TEXT NOT NULL
);

ALTER TABLE pages ADD COLUMN IF NOT EXISTS etag TEXT NOT NULL DEFAULT '';
ALTER TABLE pages ADD COLUMN IF NOT EXISTS last_modified TEXT NOT NULL DEFAULT '';
ALTER TABLE pages ADD COLUMN IF NOT EXISTS sim_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE pages ADD COLUMN IF NOT EXISTS duplicate_of TEXT NOT NULL DEFAULT '';
ALTER TABLE pages ADD COLUMN IF NOT EXISTS near_duplicate_of TEXT NOT NULL DEFAULT '';
ALTER TABLE pages ADD COLUMN IF NOT EXISTS run_id TEXT NOT NULL DEFAULT 'legacy';

DELETE FROM pages older
USING pages newer
WHERE older.run_id = newer.run_id
  AND older.url = newer.url
  AND (older.fetched_at, older.id) < (newer.fetched_at, newer.id);

DROP INDEX IF EXISTS pages_url_unique;
CREATE UNIQUE INDEX IF NOT EXISTS pages_run_url_unique ON pages (run_id, url);

CREATE TABLE IF NOT EXISTS discovered_urls (
    run_id TEXT NOT NULL DEFAULT 'legacy',
    url TEXT NOT NULL,
    host TEXT NOT NULL,
    depth INTEGER NOT NULL,
    status TEXT NOT NULL,
    discovered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE discovered_urls ADD COLUMN IF NOT EXISTS run_id TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE discovered_urls DROP CONSTRAINT IF EXISTS discovered_urls_pkey;
CREATE UNIQUE INDEX IF NOT EXISTS discovered_urls_run_url_unique ON discovered_urls (run_id, url);

CREATE TABLE IF NOT EXISTS pending_urls (
    run_id TEXT NOT NULL DEFAULT 'legacy',
    url TEXT NOT NULL,
    host TEXT NOT NULL,
    depth INTEGER NOT NULL,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE pending_urls ADD COLUMN IF NOT EXISTS run_id TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE pending_urls DROP CONSTRAINT IF EXISTS pending_urls_pkey;
CREATE UNIQUE INDEX IF NOT EXISTS pending_urls_run_url_unique ON pending_urls (run_id, url);

CREATE TABLE IF NOT EXISTS recrawl_queue (
    run_id TEXT NOT NULL DEFAULT 'legacy',
    url TEXT NOT NULL,
    host TEXT NOT NULL,
    depth INTEGER NOT NULL,
    due_at TIMESTAMPTZ NOT NULL
);
ALTER TABLE recrawl_queue ADD COLUMN IF NOT EXISTS run_id TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE recrawl_queue DROP CONSTRAINT IF EXISTS recrawl_queue_pkey;
CREATE UNIQUE INDEX IF NOT EXISTS recrawl_queue_run_url_unique ON recrawl_queue (run_id, url);`
	if _, err := p.db.ExecContext(ctx, query); err != nil {
		return fmt.Errorf("create pages table: %w", err)
	}
	return nil
}

func (p *Postgres) RecordURL(ctx context.Context, record URLRecord) (bool, error) {
	const query = `
INSERT INTO discovered_urls (run_id, url, host, depth, status)
VALUES ($1, $2, $3, $4, 'queued')
ON CONFLICT (run_id, url) DO NOTHING;`
	result, err := p.db.ExecContext(ctx, query, runctx.ID(ctx), record.URL, record.Host, record.Depth)
	if err != nil {
		return false, fmt.Errorf("record URL: %w", err)
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (p *Postgres) URLStatus(ctx context.Context, rawURL string) (string, error) {
	var status string
	err := p.db.QueryRowContext(ctx, `SELECT status FROM discovered_urls WHERE run_id = $1 AND url = $2`, runctx.ID(ctx), rawURL).Scan(&status)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read URL status: %w", err)
	}
	return status, nil
}

func (p *Postgres) MarkURL(ctx context.Context, rawURL, status string) error {
	const query = `UPDATE discovered_urls SET status = $3 WHERE run_id = $1 AND url = $2;`
	if _, err := p.db.ExecContext(ctx, query, runctx.ID(ctx), rawURL, status); err != nil {
		return fmt.Errorf("mark URL: %w", err)
	}
	return nil
}

func (p *Postgres) SavePendingURL(ctx context.Context, record URLRecord) error {
	const query = `
INSERT INTO pending_urls (run_id, url, host, depth)
VALUES ($1, $2, $3, $4)
ON CONFLICT (run_id, url) DO NOTHING;`
	if _, err := p.db.ExecContext(ctx, query, runctx.ID(ctx), record.URL, record.Host, record.Depth); err != nil {
		return fmt.Errorf("save pending URL: %w", err)
	}
	return nil
}

func (p *Postgres) QueuedURLs(ctx context.Context, limit int) ([]URLRecord, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT url, host, depth FROM discovered_urls WHERE run_id = $1 AND status = 'queued' ORDER BY discovered_at LIMIT $2`, runctx.ID(ctx), limit)
	if err != nil {
		return nil, fmt.Errorf("list queued URLs: %w", err)
	}
	defer rows.Close()
	var records []URLRecord
	for rows.Next() {
		var record URLRecord
		if err := rows.Scan(&record.URL, &record.Host, &record.Depth); err != nil {
			return nil, fmt.Errorf("scan queued URL: %w", err)
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

func (p *Postgres) TakePendingURLs(ctx context.Context, host string, limit int) ([]URLRecord, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin pending URL refill: %w", err)
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT url, host, depth FROM pending_urls WHERE run_id = $1 AND host = $2 ORDER BY queued_at LIMIT $3 FOR UPDATE SKIP LOCKED`, runctx.ID(ctx), host, limit)
	if err != nil {
		return nil, fmt.Errorf("read pending URLs: %w", err)
	}
	var records []URLRecord
	for rows.Next() {
		var record URLRecord
		if err := rows.Scan(&record.URL, &record.Host, &record.Depth); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan pending URL: %w", err)
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	for _, record := range records {
		if _, err := tx.ExecContext(ctx, `DELETE FROM pending_urls WHERE run_id = $1 AND url = $2`, runctx.ID(ctx), record.URL); err != nil {
			return nil, fmt.Errorf("delete pending URL: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit pending URL refill: %w", err)
	}
	return records, nil
}

func (p *Postgres) Outstanding(ctx context.Context) (queued, leased int64, err error) {
	err = p.db.QueryRowContext(ctx, `
SELECT COUNT(*) FILTER (WHERE status = 'queued'),
       COUNT(*) FILTER (WHERE status = 'leased')
FROM discovered_urls
WHERE run_id = $1`, runctx.ID(ctx)).Scan(&queued, &leased)
	if err != nil {
		err = fmt.Errorf("count outstanding URLs: %w", err)
	}
	return
}

func (p *Postgres) LatestValidators(ctx context.Context, rawURL string) (Validators, error) {
	var validators Validators
	err := p.db.QueryRowContext(ctx, `SELECT etag, last_modified FROM pages WHERE run_id = $1 AND url = $2 ORDER BY fetched_at DESC, id DESC LIMIT 1`, runctx.ID(ctx), rawURL).Scan(&validators.ETag, &validators.LastModified)
	if err == sql.ErrNoRows {
		return validators, nil
	}
	if err != nil {
		return Validators{}, fmt.Errorf("read page validators: %w", err)
	}
	return validators, nil
}

func (p *Postgres) FindExactDuplicate(ctx context.Context, rawURL, bodyHash string) (string, error) {
	var duplicate string
	err := p.db.QueryRowContext(ctx, `SELECT url FROM pages WHERE run_id = $1 AND body_hash = $2 AND url <> $3 ORDER BY fetched_at DESC, id DESC LIMIT 1`, runctx.ID(ctx), bodyHash, rawURL).Scan(&duplicate)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("find exact duplicate: %w", err)
	}
	return duplicate, nil
}

func (p *Postgres) FindNearDuplicate(ctx context.Context, rawURL, simHash string, maxDistance int) (string, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT url, sim_hash FROM pages WHERE run_id = $1 AND sim_hash <> '' AND url <> $2 ORDER BY fetched_at DESC LIMIT 1000`, runctx.ID(ctx), rawURL)
	if err != nil {
		return "", fmt.Errorf("find near duplicate: %w", err)
	}
	defer rows.Close()
	var candidate, encoded string
	for rows.Next() {
		if err := rows.Scan(&candidate, &encoded); err != nil {
			return "", err
		}
		left, leftErr := strconv.ParseUint(encoded, 16, 64)
		right, rightErr := strconv.ParseUint(simHash, 16, 64)
		if leftErr == nil && rightErr == nil && dedupe.Distance(left, right) <= maxDistance {
			return candidate, nil
		}
	}
	return "", rows.Err()
}

func (p *Postgres) ScheduleStalePages(ctx context.Context, ageSeconds int64, limit int) (int, error) {
	result, err := p.db.ExecContext(ctx, `
INSERT INTO recrawl_queue (run_id, url, host, depth, due_at)
SELECT $3, url, split_part(url, '/', 3), 0, now()
FROM pages
WHERE run_id = $3 AND fetched_at < now() - ($1 * interval '1 second')
GROUP BY run_id, url
ORDER BY max(fetched_at)
LIMIT $2
ON CONFLICT (run_id, url) DO NOTHING`, ageSeconds, limit, runctx.ID(ctx))
	if err != nil {
		return 0, fmt.Errorf("schedule stale pages: %w", err)
	}
	count, err := result.RowsAffected()
	return int(count), err
}

func (p *Postgres) TakeDueRecrawls(ctx context.Context, limit int) ([]URLRecord, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin recrawl batch: %w", err)
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT url, host, depth FROM recrawl_queue WHERE run_id = $1 AND due_at <= now() ORDER BY due_at LIMIT $2 FOR UPDATE SKIP LOCKED`, runctx.ID(ctx), limit)
	if err != nil {
		return nil, fmt.Errorf("read recrawl batch: %w", err)
	}
	var records []URLRecord
	for rows.Next() {
		var record URLRecord
		if err := rows.Scan(&record.URL, &record.Host, &record.Depth); err != nil {
			rows.Close()
			return nil, err
		}
		records = append(records, record)
	}
	rows.Close()
	for _, record := range records {
		if _, err := tx.ExecContext(ctx, `DELETE FROM recrawl_queue WHERE run_id = $1 AND url = $2`, runctx.ID(ctx), record.URL); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return records, nil
}

func (p *Postgres) SavePage(ctx context.Context, page Page) error {
	const query = `
	INSERT INTO pages (run_id, url, fetched_at, status, content_type, etag, last_modified, body_hash, sim_hash, duplicate_of, near_duplicate_of, raw_path, title, text_length, link_count, error)
	VALUES ($1, $2, to_timestamp($3), $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
	ON CONFLICT (run_id, url) DO UPDATE SET
	  fetched_at = EXCLUDED.fetched_at,
	  status = EXCLUDED.status,
	  content_type = EXCLUDED.content_type,
	  etag = EXCLUDED.etag,
	  last_modified = EXCLUDED.last_modified,
	  body_hash = EXCLUDED.body_hash,
	  sim_hash = EXCLUDED.sim_hash,
	  duplicate_of = EXCLUDED.duplicate_of,
	  near_duplicate_of = EXCLUDED.near_duplicate_of,
	  raw_path = EXCLUDED.raw_path,
	  title = EXCLUDED.title,
	  text_length = EXCLUDED.text_length,
	  link_count = EXCLUDED.link_count,
	  error = EXCLUDED.error;`
	if _, err := p.db.ExecContext(ctx, query, runctx.ID(ctx), page.URL, page.FetchedAt, page.Status, page.ContentType, page.ETag, page.LastModified, page.BodyHash, page.SimHash, page.DuplicateOf, page.NearDuplicateOf, page.RawPath, page.Title, page.TextLength, page.LinkCount, page.Err); err != nil {
		return fmt.Errorf("save page: %w", err)
	}
	return nil
}

package store

import (
	"context"
	"database/sql"
	"fmt"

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
    url TEXT NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL,
    status INTEGER NOT NULL,
    content_type TEXT NOT NULL,
    etag TEXT NOT NULL DEFAULT '',
    last_modified TEXT NOT NULL DEFAULT '',
    body_hash TEXT NOT NULL,
    raw_path TEXT NOT NULL,
    title TEXT NOT NULL,
    text_length INTEGER NOT NULL,
    link_count INTEGER NOT NULL,
    error TEXT NOT NULL
);

ALTER TABLE pages ADD COLUMN IF NOT EXISTS etag TEXT NOT NULL DEFAULT '';
ALTER TABLE pages ADD COLUMN IF NOT EXISTS last_modified TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS discovered_urls (
    url TEXT PRIMARY KEY,
    host TEXT NOT NULL,
    depth INTEGER NOT NULL,
    status TEXT NOT NULL,
    discovered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pending_urls (
    url TEXT PRIMARY KEY,
    host TEXT NOT NULL,
    depth INTEGER NOT NULL,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT now()
);`
	if _, err := p.db.ExecContext(ctx, query); err != nil {
		return fmt.Errorf("create pages table: %w", err)
	}
	return nil
}

func (p *Postgres) RecordURL(ctx context.Context, record URLRecord) (bool, error) {
	const query = `
INSERT INTO discovered_urls (url, host, depth, status)
VALUES ($1, $2, $3, 'queued')
ON CONFLICT (url) DO NOTHING;`
	result, err := p.db.ExecContext(ctx, query, record.URL, record.Host, record.Depth)
	if err != nil {
		return false, fmt.Errorf("record URL: %w", err)
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (p *Postgres) MarkURL(ctx context.Context, rawURL, status string) error {
	const query = `UPDATE discovered_urls SET status = $2 WHERE url = $1;`
	if _, err := p.db.ExecContext(ctx, query, rawURL, status); err != nil {
		return fmt.Errorf("mark URL: %w", err)
	}
	return nil
}

func (p *Postgres) SavePendingURL(ctx context.Context, record URLRecord) error {
	const query = `
INSERT INTO pending_urls (url, host, depth)
VALUES ($1, $2, $3)
ON CONFLICT (url) DO NOTHING;`
	if _, err := p.db.ExecContext(ctx, query, record.URL, record.Host, record.Depth); err != nil {
		return fmt.Errorf("save pending URL: %w", err)
	}
	return nil
}

func (p *Postgres) QueuedURLs(ctx context.Context, limit int) ([]URLRecord, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT url, host, depth FROM discovered_urls WHERE status = 'queued' ORDER BY discovered_at LIMIT $1`, limit)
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
	rows, err := tx.QueryContext(ctx, `SELECT url, host, depth FROM pending_urls WHERE host = $1 ORDER BY queued_at LIMIT $2 FOR UPDATE SKIP LOCKED`, host, limit)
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
		if _, err := tx.ExecContext(ctx, `DELETE FROM pending_urls WHERE url = $1`, record.URL); err != nil {
			return nil, fmt.Errorf("delete pending URL: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit pending URL refill: %w", err)
	}
	return records, nil
}

func (p *Postgres) LatestValidators(ctx context.Context, rawURL string) (Validators, error) {
	var validators Validators
	err := p.db.QueryRowContext(ctx, `SELECT etag, last_modified FROM pages WHERE url = $1 ORDER BY fetched_at DESC, id DESC LIMIT 1`, rawURL).Scan(&validators.ETag, &validators.LastModified)
	if err == sql.ErrNoRows {
		return validators, nil
	}
	if err != nil {
		return Validators{}, fmt.Errorf("read page validators: %w", err)
	}
	return validators, nil
}

func (p *Postgres) SavePage(ctx context.Context, page Page) error {
	const query = `
INSERT INTO pages (url, fetched_at, status, content_type, etag, last_modified, body_hash, raw_path, title, text_length, link_count, error)
VALUES ($1, to_timestamp($2), $3, $4, $5, $6, $7, $8, $9, $10, $11, $12);`
	if _, err := p.db.ExecContext(ctx, query, page.URL, page.FetchedAt, page.Status, page.ContentType, page.ETag, page.LastModified, page.BodyHash, page.RawPath, page.Title, page.TextLength, page.LinkCount, page.Err); err != nil {
		return fmt.Errorf("save page: %w", err)
	}
	return nil
}

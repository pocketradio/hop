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
    body_hash TEXT NOT NULL,
    raw_path TEXT NOT NULL,
    title TEXT NOT NULL,
    text_length INTEGER NOT NULL,
    link_count INTEGER NOT NULL,
    error TEXT NOT NULL
);`
	if _, err := p.db.ExecContext(ctx, query); err != nil {
		return fmt.Errorf("create pages table: %w", err)
	}
	return nil
}

func (p *Postgres) SavePage(ctx context.Context, page Page) error {
	const query = `
INSERT INTO pages (url, fetched_at, status, content_type, body_hash, raw_path, title, text_length, link_count, error)
VALUES ($1, to_timestamp($2), $3, $4, $5, $6, $7, $8, $9, $10);`
	if _, err := p.db.ExecContext(ctx, query, page.URL, page.FetchedAt, page.Status, page.ContentType, page.BodyHash, page.RawPath, page.Title, page.TextLength, page.LinkCount, page.Err); err != nil {
		return fmt.Errorf("save page: %w", err)
	}
	return nil
}

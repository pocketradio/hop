package store

import "context"

type Page struct {
	URL         string
	FetchedAt   int64
	Status      int
	ContentType string
	BodyHash    string
	RawPath     string
	Title       string
	TextLength  int
	LinkCount   int
	Err         string
}

type PageStore interface {
	SavePage(context.Context, Page) error
}

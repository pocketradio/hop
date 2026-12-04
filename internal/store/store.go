package store

import "context"

type Page struct {
	URL          string
	FetchedAt    int64
	Status       int
	ContentType  string
	ETag         string
	LastModified string
	BodyHash     string
	RawPath      string
	Title        string
	TextLength   int
	LinkCount    int
	Err          string
}

type PageStore interface {
	SavePage(context.Context, Page) error
}

type Validators struct {
	ETag         string
	LastModified string
}

type ValidatorStore interface {
	LatestValidators(context.Context, string) (Validators, error)
}

type URLRecord struct {
	URL   string
	Depth int
	Host  string
}

type URLStore interface {
	RecordURL(context.Context, URLRecord) (bool, error)
	MarkURL(context.Context, string, string) error
	SavePendingURL(context.Context, URLRecord) error
	QueuedURLs(context.Context, int) ([]URLRecord, error)
	TakePendingURLs(context.Context, string, int) ([]URLRecord, error)
}

package store

import "context"

type Page struct {
	URL             string
	FetchedAt       int64
	Status          int
	ContentType     string
	ETag            string
	LastModified    string
	BodyHash        string
	SimHash         string
	DuplicateOf     string
	NearDuplicateOf string
	RawPath         string
	Title           string
	TextLength      int
	LinkCount       int
	Err             string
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

type ContentStore interface {
	FindExactDuplicate(context.Context, string, string) (string, error)
	FindNearDuplicate(context.Context, string, string, int) (string, error)
}

type RecrawlStore interface {
	ScheduleStalePages(context.Context, int64, int) (int, error)
	TakeDueRecrawls(context.Context, int) ([]URLRecord, error)
}

type URLRecord struct {
	URL   string
	Depth int
	Host  string
}

type URLStore interface {
	RecordURL(context.Context, URLRecord) (bool, error)
	URLStatus(context.Context, string) (string, error)
	MarkURL(context.Context, string, string) error
	SavePendingURL(context.Context, URLRecord) error
	QueuedURLs(context.Context, int) ([]URLRecord, error)
	TakePendingURLs(context.Context, string, int) ([]URLRecord, error)
	Outstanding(context.Context) (queued, leased int64, err error)
}

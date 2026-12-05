package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/abhi/hop/internal/store"
	"github.com/nats-io/nats.go"
)

type FetchResult struct {
	RunID      string     `json:"run_id"`
	URL        string     `json:"url"`
	Host       string     `json:"host"`
	Depth      int        `json:"depth"`
	LeaseID    string     `json:"lease_id"`
	Page       store.Page `json:"page"`
	Body       []byte     `json:"body,omitempty"`
	DelayNanos int64      `json:"delay_nanos"`
	Retries    int        `json:"retries"`
	Error      string     `json:"error,omitempty"`
	ErrorKind  string     `json:"error_kind,omitempty"`
}

type JetStream struct {
	js      nats.JetStreamContext
	stream  string
	subject string
	runID   string
}

func NewJetStream(nc *nats.Conn, stream, subject string, runIDs ...string) (*JetStream, error) {
	if stream == "" {
		stream = "HOP_FETCH_PARSE"
	}
	if subject == "" {
		subject = "hop.fetch.results"
	}
	runID := ""
	if len(runIDs) > 0 {
		runID = runIDs[0]
	}
	if runID != "" {
		stream = "HOP_RUN_" + runID + "_" + stream
		subject = "hop.run." + runID + "." + subject
	}
	js, err := nc.JetStream()
	if err != nil {
		return nil, err
	}
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}, Storage: nats.FileStorage}); err != nil && err != nats.ErrStreamNameAlreadyInUse {
		return nil, fmt.Errorf("create fetch stream: %w", err)
	}
	return &JetStream{js: js, stream: stream, subject: subject, runID: runID}, nil
}

func (j *JetStream) Publish(_ context.Context, result FetchResult) error {
	if result.RunID == "" {
		result.RunID = j.runID
	}
	body, err := json.Marshal(result)
	if err != nil {
		return err
	}
	_, err = j.js.Publish(j.subject, body)
	return err
}

func (j *JetStream) Consume(ctx context.Context, durable string, workers int, handler func(context.Context, FetchResult) error) error {
	if workers < 1 {
		workers = 1
	}
	sub, err := j.js.PullSubscribe(j.subject, durable, nats.BindStream(j.stream))
	if err != nil {
		return fmt.Errorf("subscribe fetch stream: %w", err)
	}
	defer sub.Unsubscribe()
	deliveries := make(chan *nats.Msg, workers)
	workerDone := make(chan struct{})
	for i := 0; i < workers; i++ {
		go func() {
			defer func() { workerDone <- struct{}{} }()
			for message := range deliveries {
				var result FetchResult
				if err := json.Unmarshal(message.Data, &result); err != nil {
					continue
				}
				if j.runID != "" && result.RunID != j.runID {
					continue
				}
				if err := handler(ctx, result); err != nil {
					continue
				}
				_ = message.Ack()
			}
		}()
	}
	defer func() {
		close(deliveries)
		for i := 0; i < workers; i++ {
			<-workerDone
		}
	}()

	for {
		messages, err := sub.Fetch(1, nats.MaxWait(time.Second))
		if err == nats.ErrTimeout {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		select {
		case deliveries <- messages[0]:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

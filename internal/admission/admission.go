package admission

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	"github.com/abhi/hop/internal/cluster"
	"github.com/nats-io/nats.go"
)

type Message struct {
	RunID string `json:"run_id"`
	URL   string `json:"url"`
	Depth int    `json:"depth"`
}

type LocalEnqueuer interface {
	Enqueue(context.Context, string, int) (bool, error)
}

type Publisher interface {
	Publish(context.Context, int, Message) error
}

type Router struct {
	routing   cluster.Routing
	local     LocalEnqueuer
	publisher Publisher
}

func NewRouter(routing cluster.Routing, local LocalEnqueuer, publisher Publisher) *Router {
	return &Router{routing: routing, local: local, publisher: publisher}
}

func (r *Router) Enqueue(ctx context.Context, rawURL string, depth int) (bool, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return false, nil
	}
	if r.routing.Owns(u.Host) {
		return r.local.Enqueue(ctx, rawURL, depth)
	}
	if r.publisher == nil {
		return false, fmt.Errorf("no admission publisher for shard owner %q", r.routing.Owner(u.Host))
	}
	return true, r.publisher.Publish(ctx, r.routing.Shard(u.Host), Message{URL: rawURL, Depth: depth})
}

func (r *Router) EnqueueLocal(ctx context.Context, message Message) (bool, error) {
	return r.local.Enqueue(ctx, message.URL, message.Depth)
}

func (r *Router) OwnedShards() []int { return r.routing.OwnedShards() }

type JetStream struct {
	js     nats.JetStreamContext
	stream string
	prefix string
	runID  string
}

func NewJetStream(nc *nats.Conn, stream, prefix string, runIDs ...string) (*JetStream, error) {
	if stream == "" {
		stream = "HOP_ADMISSION"
	}
	if prefix == "" {
		prefix = "hop.admission"
	}
	runID := ""
	if len(runIDs) > 0 {
		runID = runIDs[0]
	}
	if runID != "" {
		stream = "HOP_RUN_" + runID + "_ADMISSION"
		prefix = "hop.run." + runID + ".admission"
	}
	js, err := nc.JetStream()
	if err != nil {
		return nil, err
	}
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{prefix + ".>"}, Storage: nats.FileStorage}); err != nil && err != nats.ErrStreamNameAlreadyInUse {
		return nil, fmt.Errorf("create admission stream: %w", err)
	}
	return &JetStream{js: js, stream: stream, prefix: prefix, runID: runID}, nil
}

func (j *JetStream) Publish(_ context.Context, shard int, message Message) error {
	if message.RunID == "" {
		message.RunID = j.runID
	}
	body, err := json.Marshal(message)
	if err != nil {
		return err
	}
	_, err = j.js.Publish(j.subject(shard), body)
	return err
}

func (j *JetStream) Consume(ctx context.Context, shard int, durable string, handler func(context.Context, Message) error) error {
	sub, err := j.js.PullSubscribe(j.subject(shard), durable, nats.BindStream(j.stream))
	if err != nil {
		return fmt.Errorf("subscribe admission shard %d: %w", shard, err)
	}
	defer sub.Unsubscribe()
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
		for _, message := range messages {
			var admission Message
			if err := json.Unmarshal(message.Data, &admission); err != nil {
				return fmt.Errorf("decode admission message: %w", err)
			}
			if j.runID != "" && admission.RunID != j.runID {
				return fmt.Errorf("admission message run ID %q does not match %q", admission.RunID, j.runID)
			}
			if err := handler(ctx, admission); err != nil {
				continue
			}
			if err := message.Ack(); err != nil {
				return fmt.Errorf("ack admission message: %w", err)
			}
		}
	}
}

func (j *JetStream) subject(shard int) string { return fmt.Sprintf("%s.%d", j.prefix, shard) }

package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/abhi/hop/internal/store"
	"github.com/nats-io/nats.go"
)

func TestJetStreamFetchParseDelivery(t *testing.T) {
	server := os.Getenv("HOP_NATS_URL")
	if server == "" {
		t.Skip("set HOP_NATS_URL to run the NATS integration test")
	}
	nc, err := nats.Connect(server)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	suffix := time.Now().UnixNano()
	streamName := "HOP_TEST_" + fmt.Sprint(suffix)
	subject := "hop.test.fetch." + fmt.Sprint(suffix)
	js, err := NewJetStream(nc, streamName, subject)
	if err != nil {
		t.Fatal(err)
	}
	defer js.js.DeleteStream(streamName)

	want := FetchResult{URL: "https://example.com", Host: "example.com", Page: store.Page{Status: 200}, Body: []byte("body")}
	if err := js.Publish(context.Background(), want); err != nil {
		t.Fatal(err)
	}
	sub, err := js.js.PullSubscribe(subject, "test-parser", nats.BindStream(streamName))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	messages, err := sub.Fetch(1, nats.MaxWait(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	var got FetchResult
	if err := json.Unmarshal(messages[0].Data, &got); err != nil {
		t.Fatal(err)
	}
	if string(got.Body) != string(want.Body) || got.URL != want.URL {
		t.Fatalf("got=%+v want=%+v", got, want)
	}
	if err := messages[0].Ack(); err != nil {
		t.Fatal(err)
	}
}

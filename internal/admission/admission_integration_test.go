package admission

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestJetStreamAdmissionIntegration(t *testing.T) {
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
	stream := "HOP_TEST_" + fmt.Sprint(suffix)
	prefix := "hop.test." + fmt.Sprint(suffix)
	js, err := NewJetStream(nc, stream, prefix)
	if err != nil {
		t.Fatal(err)
	}
	defer js.js.DeleteStream(stream)

	want := Message{URL: "https://example.com/page", Depth: 2}
	if err := js.Publish(context.Background(), 3, want); err != nil {
		t.Fatal(err)
	}
	sub, err := js.js.PullSubscribe(js.subject(3), "integration", nats.BindStream(stream))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	messages, err := sub.Fetch(1, nats.MaxWait(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	var got Message
	if err := json.Unmarshal(messages[0].Data, &got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("got=%+v want=%+v", got, want)
	}
	if err := messages[0].Ack(); err != nil {
		t.Fatal(err)
	}
}

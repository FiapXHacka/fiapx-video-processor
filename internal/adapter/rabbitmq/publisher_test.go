package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"
	tcrabbit "github.com/testcontainers/testcontainers-go/modules/rabbitmq"

	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
)

const rabbitImage = "rabbitmq:4.2.9-management" // same version as the fiapx docker-compose

func startRabbit(t *testing.T) (*tcrabbit.RabbitMQContainer, string) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test (needs Docker)")
	}
	ctr, err := tcrabbit.Run(context.Background(), rabbitImage)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("starting %s: %v", rabbitImage, err)
	}
	uri, err := ctr.AmqpURL(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return ctr, uri
}

// listen declares a queue bound to fiapx.events with the given routing keys and returns its deliveries.
func listen(t *testing.T, uri string, keys ...string) (<-chan amqp.Delivery, *amqp.Channel) {
	t.Helper()
	conn, err := amqp.Dial(uri)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.ExchangeDeclare(Exchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Delete synchronously: an exclusive queue dropped with its connection disappears asynchronously,
	// and a publish routed to it meanwhile is nacked, leaking into the next subtest.
	t.Cleanup(func() { _, _ = ch.QueueDelete(q.Name, false, false, false) })
	for _, k := range keys {
		if err := ch.QueueBind(q.Name, k, Exchange, false, nil); err != nil {
			t.Fatal(err)
		}
	}
	deliveries, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return deliveries, ch
}

func receive(t *testing.T, deliveries <-chan amqp.Delivery) amqp.Delivery {
	t.Helper()
	select {
	case d := <-deliveries:
		return d
	case <-time.After(10 * time.Second):
		t.Fatal("no message received")
		return amqp.Delivery{}
	}
}

func newPublisher(t *testing.T, uri string) *Publisher {
	t.Helper()
	p, err := NewPublisher(PublisherConfig{URI: uri, Bucket: "fiapx-videos-test", ConfirmTimeout: 5 * time.Second},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewPublisher() error = %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	p.now = func() time.Time { return fixedNow }
	return p
}

func TestPublisher(t *testing.T) {
	ctr, uri := startRabbit(t)
	ctx := context.Background()
	job := testJob()

	t.Run("publishes confirmed, persistent CloudEvents with the routing key as type", func(t *testing.T) {
		deliveries, _ := listen(t, uri, "video.#")
		p := newPublisher(t, uri)

		failure := &core.ProcessingError{Code: core.ErrVideoTooLong, Message: "o vídeo tem 601 s"}
		result := core.Result{FrameCount: 3, DurationSeconds: 3, ResultKey: core.ResultKey(userID, videoID), SizeBytes: 10}
		if err := p.ProcessingStarted(ctx, job); err != nil {
			t.Fatalf("ProcessingStarted() error = %v", err)
		}
		if err := p.Processed(ctx, job, result); err != nil {
			t.Fatalf("Processed() error = %v", err)
		}
		if err := p.ProcessingFailed(ctx, job, failure); err != nil {
			t.Fatalf("ProcessingFailed() error = %v", err)
		}

		for _, want := range []struct{ typ, id string }{
			{TypeProcessingStarted, NewProcessingStarted(job, fixedNow).ID},
			{TypeProcessed, NewProcessed(job, result, "fiapx-videos-test", fixedNow).ID},
			{TypeProcessingFailed, NewProcessingFailed(job, failure, fixedNow).ID},
		} {
			d := receive(t, deliveries)
			if d.RoutingKey != want.typ || d.Type != want.typ || d.MessageId != want.id ||
				d.ContentType != ContentType || d.DeliveryMode != amqp.Persistent {
				t.Fatalf("delivery = key %q type %q id %q content %q mode %d; want %s %s",
					d.RoutingKey, d.Type, d.MessageId, d.ContentType, d.DeliveryMode, want.typ, want.id)
			}
			var ev map[string]any
			if err := json.Unmarshal(d.Body, &ev); err != nil {
				t.Fatal(err)
			}
			if ev["id"] != want.id || ev["traceparent"] != traceParent || ev["source"] != Source {
				t.Fatalf("body = %s", d.Body)
			}
		}
	})

	t.Run("an event without a bound queue fails instead of being dropped", func(t *testing.T) {
		// Only video.processed has a queue in this subtest.
		deliveries, _ := listen(t, uri, TypeProcessed)
		p := newPublisher(t, uri)
		_ = deliveries

		err := p.ProcessingStarted(ctx, job)

		if !errors.Is(err, ErrUnroutable) {
			t.Fatalf("ProcessingStarted() error = %v, want ErrUnroutable", err)
		}
		// The channel stays usable: the next routable event goes through.
		if err := p.Processed(ctx, job, core.Result{FrameCount: 1, ResultKey: "k"}); err != nil {
			t.Fatalf("Processed() after an unroutable event error = %v", err)
		}
		if d := receive(t, deliveries); d.RoutingKey != TypeProcessed {
			t.Fatalf("got %s", d.RoutingKey)
		}
	})

	t.Run("reconnects after the broker closes the connection", func(t *testing.T) {
		p := newPublisher(t, uri)

		p.mu.Lock()
		closed := p.conn.NotifyClose(make(chan *amqp.Error, 1))
		p.mu.Unlock()
		if code, _, err := ctr.Exec(ctx, []string{"rabbitmqctl", "close_all_connections", "test: forced close"}); err != nil || code != 0 {
			t.Fatalf("closing connections: code %d, err %v", code, err)
		}
		select {
		case reason := <-closed:
			t.Logf("connection closed by the broker: %v", reason)
		case <-time.After(10 * time.Second):
			t.Fatal("the client did not notice the closed connection")
		}
		// The forced close also drops every other connection, so the listener comes after it.
		deliveries, _ := listen(t, uri, TypeProcessed)

		if err := p.Processed(ctx, job, core.Result{FrameCount: 1, ResultKey: "k"}); err != nil {
			t.Fatalf("Processed() after reconnect error = %v", err)
		}
		if d := receive(t, deliveries); d.RoutingKey != TypeProcessed {
			t.Fatalf("got %s", d.RoutingKey)
		}
		if err := p.Check(ctx); err != nil {
			t.Fatalf("Check() error = %v", err)
		}
	})

	t.Run("close is idempotent", func(t *testing.T) {
		p := newPublisher(t, uri)
		if err := p.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		if err := p.Close(); err != nil {
			t.Fatalf("second Close() error = %v", err)
		}
	})
}

func TestNewPublisher_Validation(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, err := NewPublisher(PublisherConfig{Bucket: "b"}, log); err == nil {
		t.Error("want error without URI")
	}
	if _, err := NewPublisher(PublisherConfig{URI: "amqp://localhost:1/"}, log); err == nil {
		t.Error("want error without bucket")
	}
	if _, err := NewPublisher(PublisherConfig{URI: "amqp://guest:guest@127.0.0.1:1/", Bucket: "b"}, log); err == nil {
		t.Error("want error when the broker is unreachable")
	}
}

package rabbitmq

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
)

const uploadedBody = `{
  "specversion": "1.0", "id": "0193a000-0000-7000-8000-000000000001", "source": "fiapx/video-api",
  "type": "video.uploaded", "time": "2026-12-08T21:04:05Z", "subject": "` + videoID + `",
  "dataschema": "fiapx/video.uploaded/v1", "datacontenttype": "application/json", "traceparent": "` + traceParent + `",
  "data": {"videoId": "` + videoID + `", "userId": "` + userID + `", "fileName": "aula.mp4", "contentType": "video/mp4",
           "sizeBytes": 1048576, "storage": {"bucket": "fiapx-videos-local", "key": "uploads/` + userID + `/` + videoID + `/aula.mp4"},
           "options": {"fps": 2}}
}`

func TestDecodeJob(t *testing.T) {
	t.Run("maps the event and takes the attempt from the delivery count", func(t *testing.T) {
		job, err := decodeJob(amqp.Delivery{Body: []byte(uploadedBody), Headers: amqp.Table{"x-delivery-count": int64(2)}}, 1)
		if err != nil {
			t.Fatal(err)
		}
		want := core.Job{
			MessageID: "0193a000-0000-7000-8000-000000000001", VideoID: videoID, UserID: userID, FileName: "aula.mp4",
			ContentType: "video/mp4", SizeBytes: 1 << 20, SourceKey: "uploads/" + userID + "/" + videoID + "/aula.mp4",
			FPS: 2, Attempt: 3, TraceParent: traceParent,
		}
		if job != want {
			t.Fatalf("job = %+v\nwant  %+v", job, want)
		}
		if err := job.Validate(); err != nil {
			t.Fatalf("decoded job is invalid: %v", err)
		}
	})

	t.Run("first delivery without options uses the default fps", func(t *testing.T) {
		body := `{"id":"x","type":"video.uploaded","data":{"videoId":"v","storage":{"key":"k"}}}`
		job, err := decodeJob(amqp.Delivery{Body: []byte(body)}, 1)
		if err != nil || job.FPS != 1 || job.Attempt != 1 {
			t.Fatalf("job = %+v, err = %v", job, err)
		}
	})

	for name, body := range map[string]string{
		"without id":   `{"type":"video.uploaded","data":{}}`,
		"another type": `{"id":"x","type":"video.processed","data":{}}`,
	} {
		t.Run("ignores an envelope "+name, func(t *testing.T) {
			if _, err := decodeJob(amqp.Delivery{Body: []byte(body)}, 1); !errors.Is(err, errIgnored) {
				t.Fatalf("err = %v, want errIgnored", err)
			}
		})
	}

	for name, body := range map[string]string{
		"invalid json": `{`,
		"invalid data": `{"id":"x","type":"video.uploaded","data":{"sizeBytes":"big"}}`,
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			if _, err := decodeJob(amqp.Delivery{Body: []byte(body)}, 1); err == nil || errors.Is(err, errIgnored) {
				t.Fatalf("err = %v, want a decoding error", err)
			}
		})
	}

	t.Run("delivery count header types", func(t *testing.T) {
		for _, v := range []any{int64(4), int32(4), 4} {
			if n := deliveryCount(amqp.Delivery{Headers: amqp.Table{"x-delivery-count": v}}); n != 4 {
				t.Errorf("deliveryCount(%T) = %d", v, n)
			}
		}
	})
}

func TestNewConsumer_Validation(t *testing.T) {
	ok := ConsumerConfig{URI: "amqp://x", Concurrency: 1, DefaultFPS: 1, JobTimeout: time.Minute}
	for name, mutate := range map[string]func(*ConsumerConfig){
		"uri":         func(c *ConsumerConfig) { c.URI = "" },
		"concurrency": func(c *ConsumerConfig) { c.Concurrency = 0 },
		"fps":         func(c *ConsumerConfig) { c.DefaultFPS = 0 },
		"job timeout": func(c *ConsumerConfig) { c.JobTimeout = 0 },
	} {
		cfg := ok
		mutate(&cfg)
		if _, err := NewConsumer(cfg, nil, discard()); err == nil {
			t.Errorf("want error for invalid %s", name)
		}
	}
	c, err := NewConsumer(ok, nil, discard())
	if err != nil {
		t.Fatal(err)
	}
	if c.Check(context.Background()) == nil {
		t.Error("Check() must fail before consuming")
	}
}

// processorFunc adapts a function to Processor.
type processorFunc func(ctx context.Context, job core.Job) error

func (f processorFunc) Process(ctx context.Context, job core.Job) error { return f(ctx, job) }

type running struct {
	consumer *Consumer
	stop     context.CancelFunc
	done     chan error
}

// startConsumer runs a consumer until the test ends and waits until it is consuming.
func startConsumer(t *testing.T, uri string, concurrency int, proc processorFunc) *running {
	t.Helper()
	c, err := NewConsumer(ConsumerConfig{URI: uri, Concurrency: concurrency, DefaultFPS: 1, JobTimeout: time.Minute}, proc, discard())
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	r := &running{consumer: c, stop: stop, done: make(chan error, 1)}
	go func() { r.done <- c.Run(ctx) }()
	t.Cleanup(func() { r.shutdown(t) })
	eventually(t, "consumer ready", func() bool { return c.Check(ctx) == nil })
	return r
}

func (r *running) shutdown(t *testing.T) {
	t.Helper()
	r.stop()
	select {
	case err := <-r.done:
		if err != nil {
			t.Errorf("Run() error = %v", err)
		}
		r.done <- nil // later calls return at once
	case <-time.After(20 * time.Second):
		t.Fatal("Run() did not return after shutdown")
	}
}

// broker is a test client for publishing and inspecting the queues. It lives as long as the test
// that created it, so its methods take the (sub)test that uses it.
type broker struct {
	ch *amqp.Channel
}

func newBroker(t *testing.T, uri string) *broker {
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
	return &broker{ch: ch}
}

func (b *broker) publish(t *testing.T, routingKey, body string) {
	t.Helper()
	err := b.ch.PublishWithContext(context.Background(), Exchange, routingKey, true, false,
		amqp.Publishing{ContentType: ContentType, DeliveryMode: amqp.Persistent, Body: []byte(body)})
	if err != nil {
		t.Fatal(err)
	}
}

// ready returns the ready messages of a queue (unacked ones are not counted).
func (b *broker) ready(t *testing.T, queue string) int {
	t.Helper()
	q, err := b.ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return q.Messages
}

func (b *broker) purge(t *testing.T) {
	t.Helper()
	for _, q := range []string{Queue, DeadLetterQueue} {
		if _, err := b.ch.QueuePurge(q, false); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConsumer(t *testing.T) {
	ctr, uri := startRabbit(t)

	// Declares the topology once, so the broker client can publish and inspect.
	first := startConsumer(t, uri, 1, func(context.Context, core.Job) error { return nil })
	first.shutdown(t)
	b := newBroker(t, uri)
	parent := t

	t.Run("acks the message after the outcome was published", func(t *testing.T) {
		b.purge(t)
		jobs := make(chan core.Job, 1)
		r := startConsumer(t, uri, 1, func(_ context.Context, job core.Job) error { jobs <- job; return nil })

		b.publish(t, TypeVideoUploaded, uploadedBody)

		job := receiveJob(t, jobs)
		if job.VideoID != videoID || job.Attempt != 1 || job.FPS != 2 {
			t.Fatalf("job = %+v", job)
		}
		r.shutdown(t) // unacked messages would go back to ready here
		if n, dlq := b.ready(t, Queue), b.ready(t, DeadLetterQueue); n != 0 || dlq != 0 {
			t.Fatalf("ready = %d, dlq = %d; want the message acked", n, dlq)
		}
	})

	t.Run("a failure goes to the DLQ without being requeued", func(t *testing.T) {
		b.purge(t)
		var calls atomic.Int32
		startConsumer(t, uri, 1, func(context.Context, core.Job) error {
			calls.Add(1)
			return errors.New("storage unavailable")
		})

		b.publish(t, TypeVideoUploaded, uploadedBody)

		eventually(t, "message in the DLQ", func() bool { return b.ready(t, DeadLetterQueue) == 1 })
		if n := calls.Load(); n != 1 {
			t.Fatalf("processed %d times, want 1 (a reject must not redeliver)", n)
		}
	})

	t.Run("invalid messages go to the DLQ and foreign types are dropped", func(t *testing.T) {
		b.purge(t)
		var calls atomic.Int32
		startConsumer(t, uri, 1, func(_ context.Context, job core.Job) error {
			calls.Add(1)
			return job.Validate() // what the core does first
		})

		b.publish(t, TypeVideoUploaded, `not json`)
		b.publish(t, TypeVideoUploaded, `{"id":"x","type":"video.uploaded","data":{"videoId":"../etc"}}`)
		b.publish(t, TypeVideoUploaded, `{"id":"y","type":"video.something-else","data":{}}`)

		eventually(t, "2 messages in the DLQ", func() bool { return b.ready(t, DeadLetterQueue) == 2 })
		eventually(t, "queue drained", func() bool { return b.ready(t, Queue) == 0 })
		if n := calls.Load(); n != 1 {
			t.Fatalf("processor called %d times, want 1 (only the decodable video.uploaded)", n)
		}
	})

	t.Run("a job cut by a lost connection is redelivered and processed", func(t *testing.T) {
		b.purge(t)
		started := make(chan struct{})
		jobs := make(chan core.Job, 1)
		var calls atomic.Int32
		startConsumer(t, uri, 1, func(ctx context.Context, job core.Job) error {
			if calls.Add(1) == 1 {
				close(started)
				<-ctx.Done() // the consumer must cancel the job when the connection goes away
				return ctx.Err()
			}
			jobs <- job
			return nil
		})

		b.publish(t, TypeVideoUploaded, uploadedBody)
		<-started
		if code, _, err := ctr.Exec(context.Background(), []string{"rabbitmqctl", "close_all_connections", "test: worker killed"}); err != nil || code != 0 {
			t.Fatalf("closing connections: code %d, err %v", code, err)
		}

		job := receiveJob(t, jobs)
		if job.Attempt != 2 {
			t.Fatalf("attempt = %d, want 2 (the redelivery)", job.Attempt)
		}
		b = newBroker(parent, uri) // the forced close also dropped the test client
		eventually(t, "message acked", func() bool { return b.ready(t, Queue) == 0 })
		if n := b.ready(t, DeadLetterQueue); n != 0 {
			t.Fatalf("dlq = %d", n)
		}
	})

	t.Run("shutdown stops consuming but finishes the video in progress", func(t *testing.T) {
		b.purge(t)
		started := make(chan struct{}, 2)
		release := make(chan struct{})
		var finished atomic.Int32
		r := startConsumer(t, uri, 1, func(ctx context.Context, _ core.Job) error {
			started <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err() // shutdown must not cancel the job
			}
			finished.Add(1)
			return nil
		})

		b.publish(t, TypeVideoUploaded, uploadedBody)
		b.publish(t, TypeVideoUploaded, uploadedBody)
		<-started
		r.stop()
		select {
		case err := <-r.done:
			t.Fatalf("Run() returned (%v) with a video in progress", err)
		case <-time.After(500 * time.Millisecond):
		}
		if r.consumer.Check(context.Background()) == nil {
			t.Error("Check() must fail once shutdown started")
		}
		close(release)
		r.shutdown(t)

		if n := finished.Load(); n != 1 {
			t.Fatalf("finished = %d, want 1 (the second message must not be taken during shutdown)", n)
		}
		if n := b.ready(t, Queue); n != 1 {
			t.Fatalf("ready = %d, want 1 (only the untouched message left)", n)
		}
	})

	t.Run("processes WORKER_CONCURRENCY videos at the same time", func(t *testing.T) {
		b.purge(t)
		const concurrency = 3
		var mu sync.Mutex
		inFlight, peak := 0, 0
		all := make(chan struct{})
		var processed atomic.Int32
		startConsumer(t, uri, concurrency, func(context.Context, core.Job) error {
			mu.Lock()
			inFlight++
			peak = max(peak, inFlight)
			if inFlight == concurrency {
				close(all)
			}
			mu.Unlock()
			select {
			case <-all:
			case <-time.After(10 * time.Second):
			}
			mu.Lock()
			inFlight--
			mu.Unlock()
			processed.Add(1)
			return nil
		})

		for range concurrency {
			b.publish(t, TypeVideoUploaded, uploadedBody)
		}

		eventually(t, "all processed", func() bool { return processed.Load() == concurrency })
		mu.Lock()
		defer mu.Unlock()
		if peak != concurrency {
			t.Fatalf("peak = %d, want %d videos in parallel", peak, concurrency)
		}
	})
}

func receiveJob(t *testing.T, jobs <-chan core.Job) core.Job {
	t.Helper()
	select {
	case j := <-jobs:
		return j
	case <-time.After(20 * time.Second):
		t.Fatal("no job processed")
		return core.Job{}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

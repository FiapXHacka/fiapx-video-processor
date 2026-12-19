package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
)

// Exchange is the platform's topic exchange (docs/architecture/04-mensageria.md).
const Exchange = "fiapx.events"

var (
	// ErrUnroutable means no queue is bound for the event: with mandatory=true the broker returns it
	// instead of silently dropping it (fiapx ADR-0007).
	ErrUnroutable = errors.New("event is unroutable: no queue bound for its routing key")
	// ErrNacked means the broker refused to take responsibility for the message.
	ErrNacked = errors.New("event was nacked by the broker")
)

// PublisherConfig configures the publisher.
type PublisherConfig struct {
	URI            string
	Bucket         string        // bucket of the results, published in video.processed
	ConfirmTimeout time.Duration // max wait for the broker confirm of one event
	ConnectionName string
}

// Publisher implements core.EventPublisher with publisher confirms and mandatory routing.
// A call returns nil only after the broker confirmed the event, which is what allows the consumer
// to ack the input message afterwards (ADR-0007). It reconnects lazily after a broken connection.
type Publisher struct {
	cfg PublisherConfig
	log *slog.Logger
	now func() time.Time

	mu      sync.Mutex // one publish at a time: makes returns unambiguous and keeps ordering per video
	conn    *amqp.Connection
	ch      *amqp.Channel
	returns chan amqp.Return
}

var _ core.EventPublisher = (*Publisher)(nil)

// NewPublisher connects, enables confirms and declares the exchange (idempotent).
func NewPublisher(cfg PublisherConfig, log *slog.Logger) (*Publisher, error) {
	if cfg.URI == "" || cfg.Bucket == "" {
		return nil, errors.New("rabbitmq: URI and bucket are required")
	}
	if cfg.ConfirmTimeout <= 0 {
		cfg.ConfirmTimeout = 10 * time.Second
	}
	if cfg.ConnectionName == "" {
		cfg.ConnectionName = "video-processor-publisher"
	}
	p := &Publisher{cfg: cfg, log: log, now: time.Now}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.connect(); err != nil {
		return nil, err
	}
	return p, nil
}

// ProcessingStarted publishes video.processing-started.
func (p *Publisher) ProcessingStarted(ctx context.Context, job core.Job) error {
	ev := NewProcessingStarted(job, p.now())
	return publish(ctx, p, ev.Type, ev.ID, ev)
}

// Processed publishes video.processed.
func (p *Publisher) Processed(ctx context.Context, job core.Job, result core.Result) error {
	ev := NewProcessed(job, result, p.cfg.Bucket, p.now())
	return publish(ctx, p, ev.Type, ev.ID, ev)
}

// ProcessingFailed publishes video.processing-failed.
func (p *Publisher) ProcessingFailed(ctx context.Context, job core.Job, failure *core.ProcessingError) error {
	ev := NewProcessingFailed(job, failure, p.now())
	return publish(ctx, p, ev.Type, ev.ID, ev)
}

func publish[T any](ctx context.Context, p *Publisher, routingKey, id string, ev CloudEvent[T]) error {
	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("encoding %s: %w", routingKey, err)
	}
	if err := p.publish(ctx, routingKey, id, ev.Time, body); err != nil {
		return fmt.Errorf("publishing %s %s: %w", routingKey, id, err)
	}
	return nil
}

func (p *Publisher) publish(ctx context.Context, routingKey, id string, at time.Time, body []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.ensureConnected(); err != nil {
		return err
	}
	p.drainReturns()

	ctx, cancel := context.WithTimeout(ctx, p.cfg.ConfirmTimeout)
	defer cancel()

	confirm, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, Exchange, routingKey,
		true,  // mandatory: an unroutable event comes back instead of being dropped
		false, // immediate (not supported by RabbitMQ)
		amqp.Publishing{
			ContentType:  ContentType,
			DeliveryMode: amqp.Persistent,
			MessageId:    id,
			Timestamp:    at,
			Type:         routingKey,
			AppId:        p.cfg.ConnectionName,
			Body:         body,
		})
	if err != nil {
		p.reset()
		return fmt.Errorf("sending: %w", err)
	}

	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		// No confirm in time: the channel state is unknown, start over. The caller retries; the
		// deterministic id makes a possible duplicate harmless for the consumers.
		p.reset()
		return fmt.Errorf("waiting for confirm: %w", err)
	}
	if !acked {
		return ErrNacked
	}
	// For an unroutable mandatory message the broker sends basic.return before the ack, and the
	// client delivers it to p.returns before signaling the confirm.
	select {
	case r := <-p.returns:
		if r.MessageId == id {
			return fmt.Errorf("%w (routing key %q)", ErrUnroutable, routingKey)
		}
	default:
	}
	return nil
}

// Check is a readiness probe: the connection to the broker is open.
func (p *Publisher) Check(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.ensureConnected(); err != nil {
		return fmt.Errorf("broker: %w", err)
	}
	return nil
}

// Close releases the channel and the connection.
func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil {
		return nil
	}
	err := p.conn.Close()
	p.conn, p.ch = nil, nil
	if errors.Is(err, amqp.ErrClosed) {
		return nil
	}
	return err
}

func (p *Publisher) connect() error {
	conn, err := amqp.DialConfig(p.cfg.URI, amqp.Config{
		Heartbeat:  10 * time.Second,
		Properties: amqp.Table{"connection_name": p.cfg.ConnectionName},
	})
	if err != nil {
		return fmt.Errorf("connecting to the broker: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("opening channel: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = conn.Close()
		return fmt.Errorf("enabling publisher confirms: %w", err)
	}
	// Same arguments as local/rabbitmq/definitions.json, or the broker answers PRECONDITION_FAILED.
	if err := ch.ExchangeDeclare(Exchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		_ = conn.Close()
		return fmt.Errorf("declaring exchange %s: %w", Exchange, err)
	}
	p.conn, p.ch = conn, ch
	p.returns = ch.NotifyReturn(make(chan amqp.Return, 8))
	return nil
}

func (p *Publisher) ensureConnected() error {
	if p.conn != nil && !p.conn.IsClosed() && p.ch != nil && !p.ch.IsClosed() {
		return nil
	}
	p.reset()
	if err := p.connect(); err != nil {
		return err
	}
	p.log.Info("connected to the broker", "exchange", Exchange)
	return nil
}

func (p *Publisher) reset() {
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.conn, p.ch = nil, nil
}

// drainReturns discards returns of earlier publishes (e.g. after a timeout) so the buffer never
// fills up: a full NotifyReturn channel would block the whole connection.
func (p *Publisher) drainReturns() {
	for {
		select {
		case _, open := <-p.returns:
			if !open { // the client closes it with the channel; reading it again would spin forever
				return
			}
		default:
			return
		}
	}
}

package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/FiapXHacka/fiapx-video-processor/internal/core"
)

// Topology owned by the worker (docs/architecture/04-mensageria.md). The arguments must stay equal to
// local/rabbitmq/definitions.json in the fiapx repo, or the broker answers PRECONDITION_FAILED.
const (
	Queue              = "video-processor.video-uploaded"
	DeadLetterExchange = "fiapx.dlx"
	DeadLetterQueue    = Queue + ".dlq"
	TypeVideoUploaded  = "video.uploaded"

	deliveryLimit   = 3
	consumerTimeout = 40 * time.Minute // longer than JOB_TIMEOUT + SHUTDOWN_TIMEOUT margin (ADR-0007)

	initialReconnectDelay = time.Second
	maxReconnectDelay     = 30 * time.Second
)

// Processor is the use case the consumer drives (core.Service).
type Processor interface {
	Process(ctx context.Context, job core.Job) error
	GiveUp(ctx context.Context, job core.Job) error
}

// ConsumerConfig configures the consumer.
type ConsumerConfig struct {
	URI            string
	Concurrency    int           // videos processed at the same time: one channel with prefetch 1 each
	DefaultFPS     float64       // used when the event has no options.fps
	JobTimeout     time.Duration // limit of one delivery (download, extraction, upload, publish)
	ConnectionName string
}

// Consumer consumes video.uploaded with manual acks (ADR-0005/0007):
//
//   - outcome published (processed or failed): ack.
//   - unknown type or envelope without id: ack and log (tolerant reader).
//   - invalid data or transient failure (already retried in process): reject without requeue → DLQ.
//   - connection lost mid-job: the job is canceled and the broker redelivers the message.
//
// It also consumes the DLQ (ADR-0007): each dead-lettered video is reported with Processor.GiveUp, so the user
// learns about it (MAX_ATTEMPTS_EXCEEDED). On shutdown it stops consuming and lets the videos in progress finish.
type Consumer struct {
	cfg   ConsumerConfig
	proc  Processor
	log   *slog.Logger
	ready atomic.Bool
}

// NewConsumer validates the configuration. Nothing connects until Run.
func NewConsumer(cfg ConsumerConfig, proc Processor, log *slog.Logger) (*Consumer, error) {
	switch {
	case cfg.URI == "":
		return nil, errors.New("rabbitmq: URI is required")
	case cfg.Concurrency < 1:
		return nil, errors.New("rabbitmq: concurrency must be >= 1")
	case cfg.DefaultFPS <= 0:
		return nil, errors.New("rabbitmq: default fps must be > 0")
	case cfg.JobTimeout <= 0:
		return nil, errors.New("rabbitmq: job timeout must be > 0")
	}
	if cfg.ConnectionName == "" {
		cfg.ConnectionName = "video-processor-consumer"
	}
	return &Consumer{cfg: cfg, proc: proc, log: log}, nil
}

// Check is a readiness probe: every consumer channel is up.
func (c *Consumer) Check(context.Context) error {
	if !c.ready.Load() {
		return errors.New("consumer: not consuming")
	}
	return nil
}

// Run consumes until ctx is canceled, reconnecting with backoff when the broker goes away.
// It returns after the videos in progress were finished (each bounded by JobTimeout).
func (c *Consumer) Run(ctx context.Context) error {
	delay := initialReconnectDelay
	for {
		connected, err := c.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if connected {
			delay = initialReconnectDelay
		}
		c.log.Warn("consumer disconnected, reconnecting", "error", err, "retry_in", delay)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
		delay = min(delay*2, maxReconnectDelay)
	}
}

// session runs one connection until ctx is done or the connection breaks. connected reports whether
// consuming had started, which resets the reconnect backoff.
func (c *Consumer) session(ctx context.Context) (connected bool, err error) {
	conn, err := amqp.DialConfig(c.cfg.URI, amqp.Config{
		Heartbeat:  10 * time.Second,
		Properties: amqp.Table{"connection_name": c.cfg.ConnectionName},
	})
	if err != nil {
		return false, fmt.Errorf("connecting to the broker: %w", err)
	}
	defer func() { _ = conn.Close() }()
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))

	if err := declareTopology(conn); err != nil {
		return false, err
	}

	// Jobs survive the shutdown signal (they must finish), but not the loss of the connection: the
	// broker already gave the message to someone else, so going on would only hold the slot.
	jobsCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	var wg sync.WaitGroup
	type consuming struct {
		ch  *amqp.Channel
		tag string
	}
	lost := make(chan error, c.cfg.Concurrency+1)
	channels := make([]consuming, 0, c.cfg.Concurrency+1)
	start := func(queue, tag string, handle func(context.Context, amqp.Delivery)) error {
		ch, deliveries, err := c.consume(conn, queue, tag)
		if err != nil {
			return err
		}
		channels = append(channels, consuming{ch, tag})
		wg.Go(func() {
			for d := range deliveries {
				handle(jobsCtx, d)
			}
			lost <- fmt.Errorf("%s stopped delivering", tag)
		})
		return nil
	}
	for i := range c.cfg.Concurrency {
		err = start(Queue, consumerTag(c.cfg.ConnectionName, i), c.handle)
		if err != nil {
			break
		}
	}
	if err == nil {
		// One channel is enough: the DLQ only gets the videos that failed every attempt.
		err = start(DeadLetterQueue, c.cfg.ConnectionName+"-dlq", c.handleDeadLetter)
	}
	if err != nil {
		cancelJobs()
		_ = conn.Close() // ends the deliveries of the channels already consuming
		wg.Wait()
		return false, err
	}
	c.ready.Store(true)
	defer c.ready.Store(false)
	c.log.Info("consuming", "queue", Queue, "concurrency", c.cfg.Concurrency, "dead_letter_queue", DeadLetterQueue)

	select {
	case <-ctx.Done():
		c.ready.Store(false)
		for _, cc := range channels {
			_ = cc.ch.Cancel(cc.tag, false) // stop new deliveries, keep the current one
		}
		c.log.Info("stopped consuming, waiting for the videos in progress")
		c.wait(&wg, connClosed, cancelJobs)
		return true, nil
	case amqpErr := <-connClosed:
		cancelJobs()
		wg.Wait()
		return true, connectionClosed(amqpErr)
	case err := <-lost:
		cancelJobs()
		_ = conn.Close()
		wg.Wait()
		return true, err
	}
}

// wait blocks until the in-flight jobs finish; if the connection drops meanwhile, they are canceled.
func (c *Consumer) wait(wg *sync.WaitGroup, connClosed <-chan *amqp.Error, cancelJobs context.CancelFunc) {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case amqpErr := <-connClosed:
		c.log.Warn("connection lost during shutdown, canceling the videos in progress", "error", amqpErr)
		cancelJobs()
		<-done
	}
}

func (c *Consumer) consume(conn *amqp.Connection, queue, tag string) (*amqp.Channel, <-chan amqp.Delivery, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, nil, fmt.Errorf("opening channel: %w", err)
	}
	// Prefetch 1: a video takes minutes, so a second prefetched message would only wait here while
	// another pod could be processing it (ADR-0014).
	if err := ch.Qos(1, 0, false); err != nil {
		return nil, nil, fmt.Errorf("setting prefetch: %w", err)
	}
	deliveries, err := ch.Consume(queue, tag, false, false, false, false, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("consuming %s: %w", queue, err)
	}
	return ch, deliveries, nil
}

func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) {
	job, err := decodeJob(d, c.cfg.DefaultFPS)
	log := c.log.With("message_id", d.MessageId, "delivery_count", deliveryCount(d))
	switch {
	case errors.Is(err, errIgnored):
		log.Warn("ignoring message", "error", err)
		c.settle(log, d.Ack(false))
		return
	case err != nil:
		log.Warn("invalid video.uploaded, sending it to the DLQ", "error", err)
		c.settle(log, d.Reject(false))
		return
	}

	jobCtx, cancel := context.WithTimeout(ctx, c.cfg.JobTimeout)
	err = c.proc.Process(jobCtx, job)
	cancel()

	log = log.With("video_id", job.VideoID, "attempt", job.Attempt)
	switch {
	case err == nil:
		c.settle(log, d.Ack(false))
	case errors.Is(err, core.ErrMalformedJob):
		log.Warn("invalid video.uploaded, sending it to the DLQ", "error", err)
		c.settle(log, d.Reject(false))
	case ctx.Err() != nil:
		// Connection lost: the broker redelivers it anyway, this only helps if the channel is still up.
		log.Warn("job interrupted, returning the message", "error", err)
		c.settle(log, d.Nack(false, true))
	default:
		// Never nack(requeue=true) for a failure: the redelivery is immediate and burns the delivery limit (ADR-0007).
		log.Error("processing failed, sending the message to the DLQ", "error", err)
		c.settle(log, d.Reject(false))
	}
}

// handleDeadLetter reports a video whose message reached the DLQ: rejected after the in-process retries, over the
// delivery limit (the worker crashed on it every time) or unreadable.
//
//   - reported (processed or failed): ack.
//   - unreadable, or without valid ids: ack and log it with the body. Nobody can be told, and keeping it would
//     block this consumer; the log is the record.
//   - transient failure: nack with requeue. The DLQ has no consumer competing for it, and GiveUp already retried
//     in process, so this is not a tight loop.
func (c *Consumer) handleDeadLetter(ctx context.Context, d amqp.Delivery) {
	log := c.log.With("message_id", d.MessageId, "queue", DeadLetterQueue, "death_reason", deathReason(d))
	job, err := decodeJob(d, c.cfg.DefaultFPS)
	if err == nil {
		job.Attempt = attemptsBeforeDeath(d)
		log = log.With("video_id", job.VideoID, "attempts", job.Attempt)

		jobCtx, cancel := context.WithTimeout(ctx, c.cfg.JobTimeout)
		err = c.proc.GiveUp(jobCtx, job)
		cancel()
	}

	switch {
	case err == nil:
		log.Info("dead-lettered video reported")
		c.settle(log, d.Ack(false))
	case errors.Is(err, errIgnored), errors.Is(err, core.ErrMalformedJob), isDecodeError(err):
		log.Error("dropping a dead-lettered message that cannot be reported", "error", err, "body", truncate(d.Body, 2048))
		c.settle(log, d.Ack(false))
	default:
		log.Error("could not report the dead-lettered video, returning it to the DLQ", "error", err)
		c.settle(log, d.Nack(false, true))
	}
}

func (c *Consumer) settle(log *slog.Logger, err error) {
	if err != nil {
		// The channel is gone: the broker will redeliver, and the deterministic ids make it harmless.
		log.Warn("could not settle the message", "error", err)
	}
}

func declareTopology(conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("opening channel: %w", err)
	}
	defer func() { _ = ch.Close() }()

	steps := []struct {
		what string
		run  func() error
	}{
		{"exchange " + Exchange, func() error {
			return ch.ExchangeDeclare(Exchange, amqp.ExchangeTopic, true, false, false, false, nil)
		}},
		{"exchange " + DeadLetterExchange, func() error {
			return ch.ExchangeDeclare(DeadLetterExchange, amqp.ExchangeDirect, true, false, false, false, nil)
		}},
		{"queue " + DeadLetterQueue, func() error {
			_, err := ch.QueueDeclare(DeadLetterQueue, true, false, false, false, amqp.Table{amqp.QueueTypeArg: amqp.QueueTypeQuorum})
			return err
		}},
		{"binding " + DeadLetterQueue, func() error {
			return ch.QueueBind(DeadLetterQueue, DeadLetterQueue, DeadLetterExchange, false, nil)
		}},
		{"queue " + Queue, func() error {
			_, err := ch.QueueDeclare(Queue, true, false, false, false, amqp.Table{
				amqp.QueueTypeArg:           amqp.QueueTypeQuorum,
				"x-delivery-limit":          deliveryLimit,
				"x-dead-letter-exchange":    DeadLetterExchange,
				"x-dead-letter-routing-key": DeadLetterQueue,
				"x-consumer-timeout":        consumerTimeout.Milliseconds(),
			})
			return err
		}},
		{"binding " + Queue, func() error {
			return ch.QueueBind(Queue, TypeVideoUploaded, Exchange, false, nil)
		}},
	}
	for _, s := range steps {
		if err := s.run(); err != nil {
			return fmt.Errorf("declaring %s: %w", s.what, err)
		}
	}
	return nil
}

// connectionClosed wraps the broker reason; the client sends nil when the close was requested.
func connectionClosed(reason *amqp.Error) error {
	if reason == nil {
		return errors.New("connection closed")
	}
	return fmt.Errorf("connection closed: %w", reason)
}

func consumerTag(name string, i int) string {
	return name + "-" + strconv.Itoa(i)
}

// errIgnored marks messages that are acked and dropped (tolerant reader, 04-mensageria rule 5).
var errIgnored = errors.New("ignored")

type videoUploadedData struct {
	VideoID     string     `json:"videoId"`
	UserID      string     `json:"userId"`
	FileName    string     `json:"fileName"`
	ContentType string     `json:"contentType"`
	SizeBytes   int64      `json:"sizeBytes"`
	Storage     StorageRef `json:"storage"`
	Options     struct {
		FPS *float64 `json:"fps"`
	} `json:"options"`
}

// decodeJob turns a video.uploaded CloudEvent into a job. The ids are validated by the core.
func decodeJob(d amqp.Delivery, defaultFPS float64) (core.Job, error) {
	var ev CloudEvent[json.RawMessage]
	if err := json.Unmarshal(d.Body, &ev); err != nil {
		return core.Job{}, fmt.Errorf("%w: envelope: %w", errDecode, err)
	}
	if ev.ID == "" {
		return core.Job{}, fmt.Errorf("%w: envelope without id", errIgnored)
	}
	if ev.Type != TypeVideoUploaded {
		return core.Job{}, fmt.Errorf("%w: unexpected type %q", errIgnored, ev.Type)
	}
	var data videoUploadedData
	if err := json.Unmarshal(ev.Data, &data); err != nil {
		return core.Job{}, fmt.Errorf("%w: data: %w", errDecode, err)
	}
	fps := defaultFPS
	if data.Options.FPS != nil {
		fps = *data.Options.FPS
	}
	return core.Job{
		MessageID:   ev.ID,
		VideoID:     data.VideoID,
		UserID:      data.UserID,
		FileName:    data.FileName,
		ContentType: data.ContentType,
		SizeBytes:   data.SizeBytes,
		SourceKey:   data.Storage.Key,
		FPS:         fps,
		Attempt:     int(deliveryCount(d)) + 1,
		TraceParent: ev.TraceParent,
	}, nil
}

// errDecode marks a body that is not a readable video.uploaded.
var errDecode = errors.New("decode")

func isDecodeError(err error) bool { return errors.Is(err, errDecode) }

// deathReason is why the broker dead-lettered the message (rejected, delivery_limit, expired...), from x-death.
func deathReason(d amqp.Delivery) string {
	if death := firstDeath(d); death != nil {
		if reason, ok := death["reason"].(string); ok {
			return reason
		}
	}
	return ""
}

// attemptsBeforeDeath is how many times the main queue delivered the message, or 0 when unknown. Only over the
// delivery limit is it known (limit + 1): the DLQ does not keep the original x-delivery-count (RabbitMQ 4.2.9
// shows x-delivery-count=1 for any rejected message), so a rejected message reports no attempt.
func attemptsBeforeDeath(d amqp.Delivery) int {
	if deathReason(d) == "delivery_limit" {
		return deliveryLimit + 1
	}
	return 0
}

func firstDeath(d amqp.Delivery) amqp.Table {
	deaths, _ := d.Headers["x-death"].([]any)
	if len(deaths) == 0 {
		return nil
	}
	death, _ := deaths[0].(amqp.Table)
	return death
}

func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…"
}

// deliveryCount is how many times the quorum queue delivered the message before (0 on the first one).
func deliveryCount(d amqp.Delivery) int64 {
	switch v := d.Headers["x-delivery-count"].(type) {
	case int64:
		return v
	case int32:
		return int64(v)
	case int:
		return int64(v)
	}
	return 0
}

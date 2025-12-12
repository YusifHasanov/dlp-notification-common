package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	errors2 "github.com/YusifHasanov/dlp-notification-common/errors"
	logger "github.com/YusifHasanov/dlp-notification-common/logger"
	amqp "github.com/rabbitmq/amqp091-go"
)

// ConsumerHandler generic interface (sende zaten var idi)
type ConsumerHandler[T any] interface {
	Consume(msg *T) error
}

// Low-level handler: []byte
type RawHandler func(ctx context.Context, body []byte) error

// ConsumerOptions per-consumer config
type ConsumerOptions struct {
	Queue      string
	Prefetch   int
	Workers    int
	MaxRetries int
}

// consumer internal state
type consumer struct {
	client  *Client
	opts    *ConsumerOptions
	handler RawHandler

	ctx    context.Context
	cancel context.CancelFunc

	// Kalıcı worker pool için internal job queue
	jobs chan amqp.Delivery

	// wg sadece run() goroutine'i Client.wg ile track ediliyor,
	// worker'lar context ile yönetiliyor.
	wg sync.WaitGroup
}

// StartRawConsumer - low-level consumer (body = []byte)
func (c *Client) StartRawConsumer(
	ctx context.Context,
	opts *ConsumerOptions,
	handler RawHandler,
) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	if opts.Queue == "" {
		return fmt.Errorf("consumer: queue name required")
	}
	if opts.Prefetch <= 0 {
		opts.Prefetch = c.cfg.Prefetch
	}
	if opts.Workers <= 0 {
		opts.Workers = c.cfg.ConsumerWorkers
	}
	if opts.MaxRetries <= 0 {
		opts.MaxRetries = c.cfg.ConsumeMaxRetry
	}

	consCtx, cancel := context.WithCancel(ctx)
	cons := &consumer{
		client:  c,
		opts:    opts,
		handler: handler,
		ctx:     consCtx,
		cancel:  cancel,
		// Prefetch * 2 kadar buffer makul
		jobs: make(chan amqp.Delivery, opts.Prefetch*2),
	}

	// Kalıcı worker pool
	for i := 0; i < cons.opts.Workers; i++ {
		go cons.worker(i + 1)
	}

	c.consumersMu.Lock()
	c.consumers = append(c.consumers, cons)
	c.consumersMu.Unlock()

	// run loop: reconnect + channel yönetimi
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		cons.run()
	}()

	return nil
}

// StartJSONConsumer - generic JSON consumer (T typed)
func StartJSONConsumer[T any](
	c *Client,
	ctx context.Context,
	opts *ConsumerOptions,
	h ConsumerHandler[T],
) error {
	return c.StartRawConsumer(ctx, opts, func(ctx context.Context, body []byte) error {
		var msg T
		if err := json.Unmarshal(body, &msg); err != nil {
			return err
		}
		return h.Consume(&msg)
	})
}

// stop - consumer lifecycle
func (cons *consumer) stop() {
	cons.cancel()
}

// worker - kalıcı worker goroutine'i
func (cons *consumer) worker(workerID int) {
	for {
		select {
		case <-cons.ctx.Done():
			return
		case msg, ok := <-cons.jobs:
			if !ok {
				return
			}
			cons.processMessage(&msg)
		}
	}
}

// run - connection/channel auto-reconnect, deliverileri worker pool'a aktarır
func (cons *consumer) run() {
	for {
		if cons.ctx.Err() != nil || cons.client.closed.Load() {
			return
		}

		conn, err := cons.client.getConnection()
		if err != nil {
			time.Sleep(cons.client.cfg.ReconnectInterval)
			continue
		}

		ch, err := conn.Channel()
		if err != nil {
			logger.Error("Consumer channel open failed", map[string]any{
				"queue": cons.opts.Queue,
				"error": err,
			})
			time.Sleep(cons.client.cfg.ReconnectInterval)
			continue
		}

		if err := ch.Qos(cons.opts.Prefetch, 0, false); err != nil {
			logger.Error("Consumer QoS failed", map[string]any{
				"queue": cons.opts.Queue,
				"error": err,
			})
			_ = ch.Close()
			time.Sleep(cons.client.cfg.ReconnectInterval)
			continue
		}

		deliveries, err := ch.Consume(
			cons.opts.Queue,
			"",
			false, // autoAck
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			logger.Error("Consume failed", map[string]any{
				"queue": cons.opts.Queue,
				"error": err,
			})
			_ = ch.Close()
			time.Sleep(cons.client.cfg.ReconnectInterval)
			continue
		}

		logger.Info("Consumer started", map[string]any{
			"queue":   cons.opts.Queue,
			"workers": cons.opts.Workers,
		})

		// Channel close listener
		closeChan := ch.NotifyClose(make(chan *amqp.Error, 1))

		// deliveries'i kalıcı worker pool'a aktaracak feeder
		feederDone := make(chan struct{})
		go func() {
			defer close(feederDone)
			for {
				select {
				case <-cons.ctx.Done():
					return
				case msg, ok := <-deliveries:
					if !ok {
						return
					}
					select {
					case cons.jobs <- msg:
					case <-cons.ctx.Done():
						return
					}
				}
			}
		}()

		// Wait for close/ctx
		select {
		case <-cons.ctx.Done():
			_ = ch.Close()
		case errClose := <-closeChan:
			logger.Warn("Consumer channel closed", map[string]any{
				"queue": cons.opts.Queue,
				"error": errClose,
			})
		}

		// feeder'ın bitmesini bekle
		<-feederDone

		if cons.ctx.Err() != nil || cons.client.closed.Load() {
			_ = ch.Close()
			return
		}

		_ = ch.Close()
		// tekrar loop'a gir → reconnect & restart consumer channel
	}
}

func (cons *consumer) processMessage(msg *amqp.Delivery) {
	err := cons.handler(cons.ctx, msg.Body)
	if err == nil {
		_ = msg.Ack(false)
		return
	}

	var appErr *errors2.AppError

	// 🔹 Case 1: AppError
	if errors.As(err, &appErr) {

		//  Retry edilməyən error → birbaşa DLQ
		if !appErr.Retryable {
			logger.Warn("Non-retryable error, sending to DLQ", map[string]any{
				"queue": cons.opts.Queue,
				"code":  appErr.Code,
			})

			_ = cons.sendToDLQ(msg, err, 0)
			_ = msg.Ack(false)
			return
		}

		//  Retryable error
		retryCount := extractRetryCount(msg.Headers, cons.opts.Queue)

		if retryCount >= cons.opts.MaxRetries {
			logger.Warn("Retry limit exceeded, sending to DLQ", map[string]any{
				"queue":       cons.opts.Queue,
				"retry_count": retryCount,
			})

			_ = cons.sendToDLQ(msg, err, retryCount)
			_ = msg.Ack(false)
			return
		}

		// Retry
		logger.Info("Retrying message", map[string]any{
			"queue":       cons.opts.Queue,
			"retry_count": retryCount,
		})

		_ = msg.Reject(false)
		return
	}

	// 🔹 Case 2: Non-AppError → retry (safe default)
	logger.Warn("Unknown error type, retrying", map[string]any{
		"queue": cons.opts.Queue,
		"error": err.Error(),
	})

	_ = msg.Reject(false)
}

// DLQ helper: exchange: <queue>.dlq.dlx, routing key: queue
func (cons *consumer) sendToDLQ(msg *amqp.Delivery, handlerErr error, retryCount int) error {
	// DLQ exchange name pattern
	dlqExchange := fmt.Sprintf("%s.dlq.dlx", cons.opts.Queue)

	headers := msg.Headers
	if headers == nil {
		headers = amqp.Table{}
	}
	headers["x-original-queue"] = cons.opts.Queue
	headers["x-error"] = fmt.Sprintf("%v", handlerErr)
	headers["x-retry-count"] = retryCount

	body := msg.Body

	ctx, cancel := context.WithTimeout(cons.ctx, cons.client.cfg.PublishTimeout)
	defer cancel()

	return cons.client.publisher.publish(
		ctx,
		dlqExchange,
		cons.opts.Queue,
		msg.ContentType,
		body,
		true,
		nil,
	)
}

// extractRetryCount - x-death header'dan bu queue için retry sayısını çıkarır
func extractRetryCount(headers amqp.Table, queue string) int {
	if headers == nil {
		return 0
	}

	raw, ok := headers["x-death"]
	if !ok {
		return 0
	}

	// En sık görülen tip: []interface{}, ama []amqp.Table da olabiliyor
	switch v := raw.(type) {
	case []interface{}:
		return extractRetryCountFromSlice(v, queue)
	case []amqp.Table:
		s := make([]interface{}, 0, len(v))
		for _, t := range v {
			s = append(s, t)
		}
		return extractRetryCountFromSlice(s, queue)
	default:
		return 0
	}
}

func extractRetryCountFromSlice(items []interface{}, queue string) int {
	var max int64 = 0

	for _, item := range items {
		m, ok := item.(amqp.Table)
		if !ok {
			continue
		}

		q, _ := m["queue"].(string)
		if q != queue {
			continue
		}

		// count
		if v, ok := m["count"].(int64); ok {
			if v > max {
				max = v
			}
		}
		// delivery-count
		if v, ok := m["delivery-count"].(int64); ok {
			if v > max {
				max = v
			}
		}
	}

	return int(max)
}

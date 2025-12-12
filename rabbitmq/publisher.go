package rabbitmq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	logger "github.com/YusifHasanov/dlp-notification-common/logger"
	amqp "github.com/rabbitmq/amqp091-go"
)

type ConfirmCallback func(conf amqp.Confirmation)

// Publishing ve JSON için poollar
var publishingPool = sync.Pool{
	New: func() any {
		return &amqp.Publishing{}
	},
}

var jsonBufferPool = sync.Pool{
	New: func() any {
		return &bytes.Buffer{}
	},
}

// publisherChannel tek bir AMQP channel + kendi confirm handler'ını yönetir
type publisherChannel struct {
	parent *publisher

	mu     sync.Mutex
	ch     *amqp.Channel
	confCh <-chan amqp.Confirmation

	pending   map[uint64]chan amqp.Confirmation
	pendingMu sync.Mutex

	closed atomic.Bool
}

func newPublisherChannel(parent *publisher) *publisherChannel {
	return &publisherChannel{
		parent:  parent,
		pending: make(map[uint64]chan amqp.Confirmation),
	}
}

func (pc *publisherChannel) ensure(conn *amqp.Connection) (*amqp.Channel, error) {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	if pc.ch != nil && !pc.ch.IsClosed() && !pc.closed.Load() {
		return pc.ch, nil
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}

	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, err
	}

	confCh := ch.NotifyPublish(make(chan amqp.Confirmation, pc.parent.client.cfg.ConfirmBufferSize))

	// Eski channel varsa kapat
	if pc.ch != nil && !pc.ch.IsClosed() {
		_ = pc.ch.Close()
	}

	pc.ch = ch
	pc.confCh = confCh
	pc.closed.Store(false)

	// Pendingleri clear etmeden önce eski map'i sıfırla
	pc.clearPending(false)

	// Confirm handler'ı başlat
	go pc.handleConfirms()

	logger.Info("RabbitMQ publish channel (re)created")

	return pc.ch, nil
}

func (pc *publisherChannel) clearPending(nack bool) {
	pc.pendingMu.Lock()
	defer pc.pendingMu.Unlock()

	for seq, ch := range pc.pending {
		if nack {
			select {
			case ch <- amqp.Confirmation{DeliveryTag: seq, Ack: false}:
			default:
			}
		}
		close(ch)
	}
	pc.pending = make(map[uint64]chan amqp.Confirmation)
}

func (pc *publisherChannel) handleConfirms() {
	for conf := range pc.confCh {
		pc.pendingMu.Lock()
		ch, ok := pc.pending[conf.DeliveryTag]
		if ok {
			delete(pc.pending, conf.DeliveryTag)
		}
		pc.pendingMu.Unlock()

		if ok {
			ch <- conf
			close(ch)
		}
	}
	// confirm channel kapandı → channel muhtemelen kapanmıştır
	pc.closed.Store(true)
}

// Close publisher channel
func (pc *publisherChannel) close() {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	if pc.ch != nil {
		_ = pc.ch.Close()
	}
	pc.closed.Store(true)
	pc.clearPending(true)
}

// publisher birden fazla channel ve global async backpressure yönetir
type publisher struct {
	client *Client

	channels []*publisherChannel
	chOnce   sync.Once

	rrCounter uint64 // round-robin için

	asyncSem chan struct{} // async publish backpressure
}

func newPublisher(client *Client) *publisher {
	p := &publisher{
		client:   client,
		asyncSem: make(chan struct{}, client.cfg.MaxInFlightAsync),
	}
	p.initChannels()
	return p
}

func (p *publisher) initChannels() {
	p.chOnce.Do(func() {
		n := p.client.cfg.PublisherChannels
		p.channels = make([]*publisherChannel, n)
		for i := 0; i < n; i++ {
			p.channels[i] = newPublisherChannel(p)
		}
	})
}

func (p *publisher) nextChannel() *publisherChannel {
	p.initChannels()
	idx := atomic.AddUint64(&p.rrCounter, 1)
	return p.channels[int(idx)%len(p.channels)]
}

// Close publisher
func (p *publisher) close() {
	p.initChannels()
	for _, ch := range p.channels {
		ch.close()
	}
}

// internal publish primitive
func (p *publisher) publish(
	ctx context.Context,
	exchange, routingKey, contentType string,
	body []byte,
	waitConfirm bool,
	cb ConfirmCallback,
) error {
	if p.client.closed.Load() {
		return ErrClientClosed
	}

	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), p.client.cfg.PublishTimeout)
		defer cancel()
	}

	conn, err := p.client.getConnection()
	if err != nil {
		return err
	}

	pc := p.nextChannel()

	ch, err := pc.ensure(conn)
	if err != nil {
		return err
	}

	seq := ch.GetNextPublishSeqNo()

	// Confirm kanalı
	resultCh := make(chan amqp.Confirmation, 1)

	pc.pendingMu.Lock()
	pc.pending[seq] = resultCh
	pc.pendingMu.Unlock()

	pubPtr := publishingPool.Get().(*amqp.Publishing)
	*pubPtr = amqp.Publishing{
		ContentType:  contentType,
		Body:         body,
		DeliveryMode: amqp.Persistent,
	}

	err = ch.PublishWithContext(ctx, exchange, routingKey, true, false, *pubPtr)

	// Publishing'i sıfırla ve pool'a geri koy
	*pubPtr = amqp.Publishing{}
	publishingPool.Put(pubPtr)

	if err != nil {
		// register'i temizle
		pc.pendingMu.Lock()
		delete(pc.pending, seq)
		pc.pendingMu.Unlock()
		close(resultCh)
		return err
	}

	if !waitConfirm {
		// Async publish: confirm handler callback'e çağıracak
		if cb != nil {
			go func() {
				conf, ok := <-resultCh
				if !ok {
					return
				}
				cb(conf)
			}()
		}
		return nil
	}

	// Sync publish: confirm bekle
	select {
	case conf := <-resultCh:
		if !conf.Ack {
			return errors.New("rabbitmq: message nacked by broker")
		}
		return nil
	case <-time.After(p.client.cfg.ConfirmTimeout):
		// Timeout: pending entry temizle
		pc.pendingMu.Lock()
		delete(pc.pending, seq)
		pc.pendingMu.Unlock()
		close(resultCh)
		return errors.New("rabbitmq: publish confirm timeout")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Global tek retry mekanizması
func (c *Client) withRetry(fn func() error) error {
	var err error
	for i := 0; i < c.cfg.PublishMaxRetry; i++ {
		err = fn()
		if err == nil {
			return nil
		}
		logger.Warn("Publish failed, retrying", map[string]any{
			"attempt": i + 1,
			"error":   err,
		})
		time.Sleep(100 * time.Millisecond)
	}
	return err
}

// Public API: sync binary
func (c *Client) Publish(ctx context.Context, exchange, routingKey string, body []byte) error {
	return c.withRetry(func() error {
		return c.publisher.publish(ctx, exchange, routingKey, contentTypeOctetStream, body, true, nil)
	})
}

// Public API: sync JSON
func (c *Client) PublishJSON(ctx context.Context, exchange, routingKey string, v any) error {
	buf := jsonBufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer jsonBufferPool.Put(buf)

	enc := json.NewEncoder(buf)
	// compact JSON için SetEscapeHTML(false) vs gibi ayarlar istersen buraya eklenebilir
	if err := enc.Encode(v); err != nil {
		return err
	}

	// Encode newline ekler, bunu trimlemek istersen:
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}

	// body'yi kopyalamak istemiyorsan burayı direkt b kullanarak da bırakabilirsin
	body := make([]byte, len(b))
	copy(body, b)

	return c.withRetry(func() error {
		return c.publisher.publish(ctx, exchange, routingKey, contentTypeJSON, body, true, nil)
	})
}

// Public API: async binary (backpressure)
func (c *Client) PublishAsync(ctx context.Context, exchange, routingKey string, body []byte, cb ConfirmCallback) error {
	if c.closed.Load() {
		return ErrClientClosed
	}

	// Backpressure: bu call geri dönmeden önce buffer slotu almak zorunda
	select {
	case c.publisher.asyncSem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}

	go func() {
		defer func() { <-c.publisher.asyncSem }()

		err := c.publisher.publish(ctx, exchange, routingKey, contentTypeOctetStream, body, false, cb)
		if err != nil {
			logger.Error("Async publish failed", map[string]any{"error": err})
		}
	}()

	return nil
}

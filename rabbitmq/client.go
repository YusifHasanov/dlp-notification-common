package rabbitmq

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YusifHasanov/dlp-notification-common/logger"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Dialer - testler için soyutlama
type Dialer interface {
	Dial(url string) (*amqp.Connection, error)
}

type amqpDialer struct{}

func (amqpDialer) Dial(url string) (*amqp.Connection, error) {
	return amqp.Dial(url)
}

func init() {
	// reconnect jitter için
	rand.Seed(time.Now().UnixNano())
}

// Client - high-level RabbitMQ client
type Client struct {
	cfg    Config
	dialer Dialer

	connMu sync.RWMutex
	conn   *amqp.Connection

	publisher *publisher

	consumersMu sync.Mutex
	consumers   []*consumer

	reconnecting atomic.Bool
	closed       atomic.Bool

	wg sync.WaitGroup
}

// New - sadece in-memory struct kurar, connection henüz yok
func New(cfg Config) *Client {
	cfg = cfg.withDefaults()

	c := &Client{
		cfg:       cfg,
		dialer:    amqpDialer{},
		consumers: make([]*consumer, 0),
	}
	c.publisher = newPublisher(c)

	return c
}

// SetupConnection - ilk connection + reconnect watcher
func (c *Client) SetupConnection(ctx context.Context) error {
	if err := c.connectOnce(ctx); err != nil {
		return err
	}

	// Connection watcher
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.watchConnection(ctx)
	}()

	return nil
}

// internal: tek seferlik connect (jittered exponential backoff ile)
func (c *Client) connectOnce(ctx context.Context) error {
	backoff := c.cfg.ReconnectInterval

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if c.closed.Load() {
			return ErrClientClosed
		}

		conn, err := c.dialer.Dial(c.cfg.URL)
		if err != nil {
			logger.Error("RabbitMQ connect failed", map[string]any{"error": err, "backoff": backoff})
			// full jitter: [0, backoff]
			sleep := time.Duration(rand.Int63n(int64(backoff)))
			if sleep <= 0 {
				sleep = backoff
			}
			time.Sleep(sleep)

			backoff *= 2
			if backoff > c.cfg.MaxReconnectInterval {
				backoff = c.cfg.MaxReconnectInterval
			}
			continue
		}

		c.connMu.Lock()
		if c.conn != nil {
			_ = c.conn.Close()
		}
		c.conn = conn
		c.connMu.Unlock()

		logger.Info("RabbitMQ connected")
		return nil
	}
}

func (c *Client) getConnection() (*amqp.Connection, error) {
	c.connMu.RLock()
	conn := c.conn
	c.connMu.RUnlock()

	if conn == nil || conn.IsClosed() {
		return nil, ErrConnectionNil
	}
	return conn, nil
}

// watchConnection - connection close eventlerini dinler, reconnect tetikler
func (c *Client) watchConnection(ctx context.Context) {
	for {
		if ctx.Err() != nil || c.closed.Load() {
			return
		}

		conn, err := c.getConnection()
		if err != nil {
			time.Sleep(c.cfg.ReconnectInterval)
			continue
		}

		notify := conn.NotifyClose(make(chan *amqp.Error, 1))
		errClose, ok := <-notify
		if !ok {
			// Kanal normal kapandı, döngüye tekrar gir
			continue
		}

		if c.closed.Load() {
			return
		}

		logger.Error("RabbitMQ connection closed", map[string]any{"error": errClose})

		c.reconnect(ctx)
	}
}

func (c *Client) reconnect(ctx context.Context) {
	if !c.reconnecting.CompareAndSwap(false, true) {
		// başka goroutine reconnect ediyor
		return
	}
	defer c.reconnecting.Store(false)

	// publisher & consumers tarafında channellar kendini yenileyecek
	_ = c.connectOnce(ctx)
}

// IsConnected helper
func (c *Client) IsConnected() bool {
	conn, err := c.getConnection()
	if err != nil {
		return false
	}
	return !conn.IsClosed()
}

// Shutdown - graceful stop (publish + consumers + connection)
func (c *Client) Shutdown(ctx context.Context) error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}

	// Consumers'i kapat
	c.consumersMu.Lock()
	for _, cons := range c.consumers {
		cons.stop()
	}
	c.consumersMu.Unlock()

	// Publisher'i kapat
	c.publisher.close()

	// Connection'u kapat
	c.connMu.Lock()
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.connMu.Unlock()

	// Watcher/consumer goroutine'leri için bekle
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.wg.Wait()
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

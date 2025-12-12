package rabbitmq

import (
	"runtime"
	"time"
)

const (
	defaultPrefetch          = 500
	defaultConsumerWorkers   = 100
	defaultReconnectInterval = 2 * time.Second
	defaultMaxReconnect      = 30 * time.Second
	defaultPublishTimeout    = 5 * time.Second
	defaultConfirmTimeout    = 20 * time.Second
	defaultMaxInFlightAsync  = 1024
	defaultPublishMaxRetries = 2
	defaultConsumeMaxRetry   = 4
	defaultPublisherChannels = 4
	defaultConfirmBufferSize = 1024
	contentTypeJSON          = "application/json"
	contentTypeOctetStream   = "application/octet-stream"
)

// Config general client config
type Config struct {
	URL               string
	Prefetch          int
	ConsumerWorkers   int
	ReconnectInterval time.Duration
	ConsumeMaxRetry   int

	// Ek opsiyonlar
	MaxReconnectInterval time.Duration
	PublishTimeout       time.Duration
	ConfirmTimeout       time.Duration
	MaxInFlightAsync     int
	PublishMaxRetry      int

	// Publisher pool
	PublisherChannels int // publish için AMQP channel sayısı
	ConfirmBufferSize int // channel başına confirm buffer
}

// internal: apply defaults
func (c *Config) withDefaults() Config {
	cfg := *c

	if cfg.Prefetch <= 0 {
		cfg.Prefetch = defaultPrefetch
	}
	if cfg.ConsumerWorkers <= 0 {
		cfg.ConsumerWorkers = defaultConsumerWorkers
	}
	if cfg.ReconnectInterval <= 0 {
		cfg.ReconnectInterval = defaultReconnectInterval
	}
	if cfg.MaxReconnectInterval <= 0 {
		cfg.MaxReconnectInterval = defaultMaxReconnect
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = defaultPublishTimeout
	}
	if cfg.ConfirmTimeout <= 0 {
		cfg.ConfirmTimeout = defaultConfirmTimeout
	}
	if cfg.MaxInFlightAsync <= 0 {
		cfg.MaxInFlightAsync = defaultMaxInFlightAsync
	}
	if cfg.PublishMaxRetry <= 0 {
		cfg.PublishMaxRetry = defaultPublishMaxRetries
	}
	if cfg.ConsumeMaxRetry <= 0 {
		cfg.ConsumeMaxRetry = defaultConsumeMaxRetry
	}
	if cfg.PublisherChannels <= 0 {
		// CPU ve load açısından makul bir default
		n := runtime.NumCPU()
		if n < defaultPublisherChannels {
			n = defaultPublisherChannels
		}
		cfg.PublisherChannels = n
	}
	if cfg.ConfirmBufferSize <= 0 {
		cfg.ConfirmBufferSize = defaultConfirmBufferSize
	}

	return cfg
}

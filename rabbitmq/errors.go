package rabbitmq

import "errors"

var (
	ErrClientClosed      = errors.New("rabbitmq: client is closed")
	ErrPublishChannelNil = errors.New("rabbitmq: publish channel not ready")
	ErrConnectionNil     = errors.New("rabbitmq: connection not ready")
	ErrConsumerClosed    = errors.New("rabbitmq: consumer closed")
)

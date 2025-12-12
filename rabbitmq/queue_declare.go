package rabbitmq

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	suffixExchange = ".exchange"
	suffixRetry    = ".retry"
	suffixRetryDLX = ".retry.dlx"
	suffixDLQ      = ".dlq"
	suffixDLQDLX   = ".dlq.dlx"
)

// DeclareQueue - main + retry + DLQ topolojisini kurar
func (c *Client) DeclareQueue(queue string, ttlMs int) error {
	conn, err := c.getConnection()
	if err != nil {
		return err
	}

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	mainExchange := queue + suffixExchange
	retryQueue := queue + suffixRetry
	retryDLX := queue + suffixRetryDLX

	dlq := queue + suffixDLQ
	dlqDLX := queue + suffixDLQDLX

	// 1) MAIN EXCHANGE
	if err := ch.ExchangeDeclare(
		mainExchange,
		"direct",
		true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare main exchange: %w", err)
	}

	// 2) DLQ DLX → DLQ QUEUE
	if err := ch.ExchangeDeclare(
		dlqDLX,
		"direct",
		true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare dlq dlx: %w", err)
	}

	if _, err := ch.QueueDeclare(
		dlq,
		true, false, false, false,
		nil,
	); err != nil {
		return fmt.Errorf("declare dlq queue: %w", err)
	}

	if err := ch.QueueBind(dlq, queue, dlqDLX, false, nil); err != nil {
		return fmt.Errorf("bind dlq queue: %w", err)
	}

	// 3) RETRY DLX → RETRY QUEUE
	if err := ch.ExchangeDeclare(
		retryDLX,
		"direct",
		true, false, false, false, nil,
	); err != nil {
		return fmt.Errorf("declare retry dlx: %w", err)
	}

	if _, err := ch.QueueDeclare(
		retryQueue,
		true, false, false, false,
		amqp.Table{
			"x-message-ttl":             ttlMs,
			"x-dead-letter-exchange":    mainExchange,
			"x-dead-letter-routing-key": queue,
		},
	); err != nil {
		return fmt.Errorf("declare retry queue: %w", err)
	}

	if err := ch.QueueBind(retryQueue, retryQueue, retryDLX, false, nil); err != nil {
		return fmt.Errorf("bind retry queue: %w", err)
	}

	// 4) MAIN QUEUE (reject → retry DLX)
	if _, err := ch.QueueDeclare(
		queue,
		true, false, false, false,
		amqp.Table{
			"x-dead-letter-exchange":    retryDLX,
			"x-dead-letter-routing-key": retryQueue,
		},
	); err != nil {
		return fmt.Errorf("declare main queue: %w", err)
	}

	if err := ch.QueueBind(queue, queue, mainExchange, false, nil); err != nil {
		return fmt.Errorf("bind main queue: %w", err)
	}

	return nil
}

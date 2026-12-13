package uptime

import (
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	QueueName   = "checks"         // one message per scheduled check
	ExpiredName = "checks.expired" // checks that waited longer than Stale
)

// Job is one scheduled check: which URL, and which slot it belongs to.
type Job struct {
	URL string    `json:"url"`
	Due time.Time `json:"due"`
}

// ConnectQueue opens a RabbitMQ channel in confirm mode and declares the queues,
// waiting for the broker if it is still starting. Both roles declare the same
// queues with the same arguments, so either can start first.
func ConnectQueue(prefetch int) (*amqp.Connection, *amqp.Channel, error) {
	var conn *amqp.Connection
	for {
		var err error
		if conn, err = amqp.Dial(RabbitMQURL); err == nil {
			break
		}
		Log("queue", "waiting for RabbitMQ: %v", err)
		time.Sleep(2 * time.Second)
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, nil, err
	}
	if err = ch.Confirm(false); err != nil { // publishes are acknowledged by the broker
		return nil, nil, err
	}
	if prefetch > 0 {
		if err = ch.Qos(prefetch, 0, false); err != nil {
			return nil, nil, err
		}
	}
	// Expired jobs land here so skipped checks stay visible; capped so it cannot grow forever.
	if _, err = ch.QueueDeclare(ExpiredName, true, false, false, false,
		amqp.Table{"x-max-length": int32(100_000)}); err != nil {
		return nil, nil, err
	}
	if _, err = ch.QueueDeclare(QueueName, true, false, false, false, amqp.Table{
		"x-message-ttl":             int32(Stale.Milliseconds()),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": ExpiredName,
	}); err != nil {
		return nil, nil, err
	}
	return conn, ch, nil
}

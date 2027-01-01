// Go AMQP interop gate for HyrxMQ (M8.1).
//
// Drives the real `amqp091-go` client against build/hyrxmq-listen on a port that
// is NOT RabbitMQ's 5672 (default 5698). Verifies: connect/handshake,
// exchange+queue declare, bind, 10 publishes consumed back byte-for-byte,
// publisher confirms (Confirm/NotifyPublish), basic.return for a mandatory
// unroutable publish and channel QoS (prefetch).
//
// Port comes from HYRX_PORT (default 5698), host from HYRX_HOST (default
// 127.0.0.1). Prints GO_INTEROP=PASS or GO_INTEROP=FAIL with a detail list;
// exits 0 only on full PASS. The whole run shares a 30s context deadline.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	exchangeName = "go-ex"
	queueName    = "go-q"
	getQueueName = "go-get-q"
	getBody      = "go-basic-get-body"
	routingKey   = "go-key"
	unroutableRK = "go-no-route"
	messageCount = 10
	messagePrefx = "go-msg-"
	overallLimit = 30 * time.Second
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), overallLimit)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- run(ctx) }()

	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		err = fmt.Errorf("overall timeout after %s: %w", overallLimit, ctx.Err())
	}

	if err == nil {
		fmt.Println("GO_INTEROP=PASS")
		os.Exit(0)
	}
	fmt.Println("GO_INTEROP=FAIL")
	fmt.Printf("  %v\n", err)
	os.Exit(1)
}

func run(ctx context.Context) error {
	host := getenv("HYRX_HOST", "127.0.0.1")
	port := getenv("HYRX_PORT", "5698")
	url := fmt.Sprintf("amqp://admin:password@%s:%s/", host, port)

	dialer := &net.Dialer{Timeout: 10 * time.Second}
	cfg := amqp.Config{
		Dial: func(network, addr string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, addr)
		},
	}
	conn, err := amqp.DialConfig(url, cfg)
	if err != nil {
		return fmt.Errorf("dial %s: %w", url, err)
	}
	defer conn.Close()
	fmt.Printf("  connected to %s vhost=/\n", conn.LocalAddr())

	// Close the connection when the context fires so blocked reads unblock.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-stop:
		}
	}()

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("channel: %w", err)
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(exchangeName, "direct", false, true, false, false, nil); err != nil {
		return fmt.Errorf("exchange.declare: %w", err)
	}
	q, err := ch.QueueDeclare(queueName, false, true, true, false, nil)
	if err != nil {
		return fmt.Errorf("queue.declare: %w", err)
	}
	if err := ch.QueueBind(q.Name, routingKey, exchangeName, false, nil); err != nil {
		return fmt.Errorf("queue.bind: %w", err)
	}
	fmt.Printf("  declared direct '%s', queue '%s', bind '%s'\n", exchangeName, q.Name, routingKey)

	if err := ch.Qos(10, 0, false); err != nil {
		return fmt.Errorf("basic.qos: %w", err)
	}
	fmt.Println("  basic.qos prefetch=10 OK")

	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("confirm.select: %w", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, messageCount))
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))

	deliveries, err := ch.Consume(q.Name, "go-consumer", false, true, false, false, nil)
	if err != nil {
		return fmt.Errorf("basic.consume: %w", err)
	}

	for i := 1; i <= messageCount; i++ {
		body := fmt.Sprintf("%s%d", messagePrefx, i)
		if err := ch.PublishWithContext(ctx, exchangeName, routingKey, false, false, amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte(body),
		}); err != nil {
			return fmt.Errorf("basic.publish #%d: %w", i, err)
		}
	}
	fmt.Printf("  published %d messages on '%s'\n", messageCount, routingKey)

	for i := 0; i < messageCount; i++ {
		select {
		case c := <-confirms:
			if !c.Ack {
				return fmt.Errorf("publisher confirm nacked (deliveryTag=%d)", c.DeliveryTag)
			}
		case <-ctx.Done():
			return fmt.Errorf("publisher confirms: %w", ctx.Err())
		}
	}
	fmt.Printf("  publisher confirms OK (broker acked all %d)\n", messageCount)

	received := make([]string, 0, messageCount)
	deadline := time.After(10 * time.Second)
	for len(received) < messageCount {
		select {
		case d, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("deliveries closed after %d messages", len(received))
			}
			received = append(received, string(d.Body))
			if err := d.Ack(false); err != nil {
				return fmt.Errorf("basic.ack: %w", err)
			}
		case <-deadline:
			return fmt.Errorf("expected %d deliveries, got %d", messageCount, len(received))
		case <-ctx.Done():
			return fmt.Errorf("deliveries: %w", ctx.Err())
		}
	}
	for i, got := range received {
		want := fmt.Sprintf("%s%d", messagePrefx, i+1)
		if got != want {
			return fmt.Errorf("body mismatch at index %d: want %q, got %q", i, want, got)
		}
	}
	fmt.Printf("  consumed %d messages, bodies verified\n", len(received))

	// ---- basic.get and get-empty on a queue without a consumer ----
	if _, err := ch.QueueDeclare(getQueueName, false, true, true, false, nil); err != nil {
		return fmt.Errorf("get queue.declare: %w", err)
	}
	if err := ch.PublishWithContext(ctx, "", getQueueName, false, false, amqp.Publishing{
		Body: []byte(getBody),
	}); err != nil {
		return fmt.Errorf("get queue publish: %w", err)
	}
	got, ok, err := ch.Get(getQueueName, false)
	if err != nil {
		return fmt.Errorf("basic.get: %w", err)
	}
	if !ok {
		return fmt.Errorf("basic.get returned empty after publish")
	}
	if string(got.Body) != getBody {
		return fmt.Errorf("basic.get body mismatch: want %q, got %q", getBody, string(got.Body))
	}
	if err := got.Ack(false); err != nil {
		return fmt.Errorf("basic.get ack: %w", err)
	}
	if _, ok, err := ch.Get(getQueueName, false); err != nil {
		return fmt.Errorf("basic.get empty: %w", err)
	} else if ok {
		return fmt.Errorf("basic.get did not return empty after ack")
	}
	fmt.Println("  basic.get body verified, acked, then get-empty verified")

    // ---- basic.qos prefetch enforcement with outstanding deliveries ----
    qosQueue := "go-qos-enforcement-q"
    if err := ch.Qos(1, 0, false); err != nil {
        return fmt.Errorf("basic.qos prefetch=1: %w", err)
    }
    if _, err := ch.QueueDeclare(qosQueue, false, true, true, false, nil); err != nil {
        return fmt.Errorf("qos queue.declare: %w", err)
    }
    for i := 1; i <= 3; i++ {
        if err := ch.PublishWithContext(ctx, "", qosQueue, false, false, amqp.Publishing{
            Body: []byte(fmt.Sprintf("go-qos-%d", i)),
        }); err != nil {
            return fmt.Errorf("qos publish #%d: %w", i, err)
        }
    }
    qosDeliveries, err := ch.Consume(qosQueue, "go-qos-consumer", false, true, false, false, nil)
    if err != nil {
        return fmt.Errorf("qos basic.consume: %w", err)
    }
    var qosFirst amqp.Delivery
    select {
    case d, ok := <-qosDeliveries:
        if !ok { return fmt.Errorf("qos deliveries closed before first message") }
        qosFirst = d
    case <-time.After(5 * time.Second):
        return fmt.Errorf("prefetch=1 did not deliver first message")
    }
    select {
    case <-qosDeliveries:
        return fmt.Errorf("prefetch=1 allowed a second unacked delivery")
    case <-time.After(500 * time.Millisecond):
    }
    if err := qosFirst.Ack(false); err != nil {
        return fmt.Errorf("qos first ack: %w", err)
    }
    for i := 2; i <= 3; i++ {
        select {
        case d, ok := <-qosDeliveries:
            if !ok { return fmt.Errorf("qos deliveries closed before message %d", i) }
            if string(d.Body) != fmt.Sprintf("go-qos-%d", i) {
                return fmt.Errorf("qos message %d body mismatch: %q", i, string(d.Body))
            }
            if err := d.Ack(false); err != nil { return fmt.Errorf("qos ack #%d: %w", i, err) }
        case <-time.After(5 * time.Second):
            return fmt.Errorf("prefetch=1 did not release message %d after ack", i)
        }
    }
    fmt.Println("  basic.qos prefetch=1 enforced one outstanding delivery until acknowledgement")

    // ---- basic.nack(requeue=true) and redelivery flag ----
    nackQueue := "go-nack-q"
    nackBody := "go-nack-redelivery"
    if _, err := ch.QueueDeclare(nackQueue, false, true, true, false, nil); err != nil {
        return fmt.Errorf("nack queue.declare: %w", err)
    }
    if err := ch.PublishWithContext(ctx, "", nackQueue, false, false, amqp.Publishing{Body: []byte(nackBody)}); err != nil {
        return fmt.Errorf("nack publish: %w", err)
    }
    firstNack, ok, err := ch.Get(nackQueue, false)
    if err != nil || !ok {
        return fmt.Errorf("nack basic.get: ok=%v err=%v", ok, err)
    }
    if err := firstNack.Nack(false, true); err != nil {
        return fmt.Errorf("basic.nack(requeue=true): %w", err)
    }
    redelivery, ok, err := ch.Get(nackQueue, false)
    if err != nil || !ok {
        return fmt.Errorf("nack redelivery get: ok=%v err=%v", ok, err)
    }
    if string(redelivery.Body) != nackBody {
        return fmt.Errorf("nack redelivery body mismatch: got %q", string(redelivery.Body))
    }
    if !redelivery.Redelivered {
        return fmt.Errorf("nack redelivery flag was not set")
    }
    if err := redelivery.Ack(false); err != nil {
        return fmt.Errorf("nack redelivery ack: %w", err)
    }
    fmt.Println("  basic.nack(requeue=true) redelivered the same body with redelivered=true")

    // ---- basic.reject(requeue=true) and redelivery flag ----
    rejectQueue := "go-reject-q"
    rejectBody := "go-reject-redelivery"
    if _, err := ch.QueueDeclare(rejectQueue, false, true, true, false, nil); err != nil {
        return fmt.Errorf("reject queue.declare: %w", err)
    }
    if err := ch.PublishWithContext(ctx, "", rejectQueue, false, false, amqp.Publishing{Body: []byte(rejectBody)}); err != nil {
        return fmt.Errorf("reject publish: %w", err)
    }
    firstReject, ok, err := ch.Get(rejectQueue, false)
    if err != nil || !ok {
        return fmt.Errorf("reject basic.get: ok=%v err=%v", ok, err)
    }
    if err := firstReject.Reject(true); err != nil {
        return fmt.Errorf("basic.reject(requeue=true): %w", err)
    }
    redelivery, ok, err := ch.Get(rejectQueue, false)
    if err != nil || !ok {
        return fmt.Errorf("reject redelivery get: ok=%v err=%v", ok, err)
    }
    if string(redelivery.Body) != rejectBody {
        return fmt.Errorf("reject redelivery body mismatch: got %q", string(redelivery.Body))
    }
    if !redelivery.Redelivered {
        return fmt.Errorf("reject redelivery flag was not set")
    }
    if err := redelivery.Ack(false); err != nil {
        return fmt.Errorf("reject redelivery ack: %w", err)
    }
    fmt.Println("  basic.reject(requeue=true) redelivered the same body with redelivered=true")

	if err := ch.PublishWithContext(ctx, exchangeName, unroutableRK, true, false, amqp.Publishing{
		Body: []byte("go-unroutable"),
	}); err != nil {
		return fmt.Errorf("mandatory publish: %w", err)
	}
	select {
	case r := <-returns:
		if r.ReplyCode != 312 {
			return fmt.Errorf("basic.return replyCode=%d, want 312", r.ReplyCode)
		}
		fmt.Printf("  basic.return received for '%s' (replyCode=%d)\n", unroutableRK, r.ReplyCode)
	case <-time.After(5 * time.Second):
		return fmt.Errorf("basic.return not received for '%s'", unroutableRK)
	case <-ctx.Done():
		return fmt.Errorf("basic.return: %w", ctx.Err())
	}

	return nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

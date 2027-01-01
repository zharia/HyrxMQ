package main

import (
	"fmt"
	"net"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func getenv(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func dialTracked(url string) (amqp.Connection, net.Conn, error) {
	var raw net.Conn
	cfg := amqp.Config{
		Heartbeat: 2 * time.Second,
		Dial: func(network, addr string) (net.Conn, error) {
			conn, err := net.DialTimeout(network, addr, 10*time.Second)
			if err == nil {
				raw = conn
			}
			return conn, err
		},
	}
	conn, err := amqp.DialConfig(url, cfg)
	return *conn, raw, err
}

func main() {
	host := getenv("HYRX_HOST", "127.0.0.1")
	port := getenv("HYRX_PORT", "5702")
	user := getenv("HYRX_USER", "admin")
	pass := getenv("HYRX_PASS", "")
	queue := fmt.Sprintf("hyrx.go.inflight.%d", time.Now().UnixNano())
	url := fmt.Sprintf("amqp://%s:%s@%s:%s/", user, pass, host, port)
	body := []byte("go-inflight-unacked-redelivery")

	first, raw, err := dialTracked(url)
	if err != nil { panic(err) }
	ch1, err := first.Channel()
	if err != nil { panic(err) }
	if _, err = ch1.QueueDeclare(queue, false, false, false, false, nil); err != nil { panic(err) }
	deliveries, err := ch1.Consume(queue, "inflight-unacked", false, false, false, false, nil)
	if err != nil { panic(err) }
	if err = ch1.Publish("", queue, false, false, amqp.Publishing{Body: body}); err != nil { panic(err) }

	var original amqp.Delivery
	select {
	case d, ok := <-deliveries:
		if !ok { panic("first delivery stream closed before delivery") }
		original = d
	case <-time.After(10 * time.Second):
		panic("first unacked delivery timed out")
	}
	if string(original.Body) != string(body) { panic("first delivery body mismatch") }
	// Close the raw socket instead of calling AMQP connection.close.
	if raw == nil { panic("raw network connection not captured") }
	if err = raw.Close(); err != nil { panic(err) }
	time.Sleep(250 * time.Millisecond)

	second, err := amqp.Dial(url)
	if err != nil { panic(err) }
	defer second.Close()
	ch2, err := second.Channel()
	if err != nil { panic(err) }
	defer ch2.Close()
	var recovered amqp.Delivery
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var ok bool
		recovered, ok, err = ch2.Get(queue, false)
		if err != nil { panic(err) }
		if ok { break }
		time.Sleep(100 * time.Millisecond)
	}
	if recovered.Body == nil { panic("unacked delivery was not requeued") }
	if string(recovered.Body) != string(body) { panic("redelivered body mismatch") }
	if !recovered.Redelivered { panic("redelivered flag not set") }
	if err = recovered.Ack(false); err != nil { panic(err) }
	if _, err = ch2.QueueDelete(queue, false, false, false); err != nil { panic(err) }
	fmt.Println("GO_INFLIGHT_DISCONNECT=PASS")
	fmt.Println("unacked_delivery_requeued=PASS")
	fmt.Println("redelivered_flag=PASS")
}

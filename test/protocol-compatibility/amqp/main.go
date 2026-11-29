// S5 AMQP real-client compatibility suite.
//
// Drives a real UnifiedMQ AMQP 0-9-1 listener with the official
// github.com/rabbitmq/amqp091-go client (v1.10.0). It never speaks the wire
// protocol by hand: every case goes through amqp.Dial / Channel /
// ExchangeDeclare / QueueDeclare / QueueBind / Consume / Publish / Ack /
// Nack / Qos, so a passing run is evidence that a third-party client works
// against this adapter.
//
// Usage (the Python driver supplies the address):
//
//	./amqp_compat -addr 127.0.0.1:PORT [-case name]
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"reflect"
	"sort"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	addr = flag.String("addr", "127.0.0.1:5673", "broker host:port")
	only = flag.String("case", "", "run one case by name")
)

type result struct {
	name   string
	detail string
	err    error
}

func main() {
	flag.Parse()
	cases := []struct {
		name string
		fn   func() (string, error)
	}{
		{"amqp-connect", connect},
		{"amqp-pubsub", pubsub},
		{"amqp-direct", directRouting},
		{"amqp-fanout", fanoutRouting},
		{"amqp-topic", topicRouting},
		{"amqp-headers", headersRouting},
		{"amqp-publish-missing-exchange", publishMissingExchange},
		{"amqp-competing-consumers", competingConsumers},
		{"amqp-manual-ack", manualAck},
		{"amqp-nack-requeue", nackRequeue},
		{"amqp-unbind", unbind},
		{"amqp-queue-delete", queueDelete},
		{"amqp-passive-missing", passiveMissing},
		{"amqp-prefetch-qos", prefetchQos},
		{"amqp-multi-channel", multiChannel},
		{"amqp-backlog-before-consume", backlogBeforeConsume},
		{"amqp-purge-counts", purgeCounts},
		{"amqp-topology-flags", topologyFlags},
		{"amqp-exclusive-topology", exclusiveTopology},
		{"amqp-delete-cancels-consumer", queueDeleteCancelsConsumer},
		{"amqp-exchange-auto-delete", exchangeAutoDelete},
		{"amqp-no-local", noLocal},
		{"amqp-transactions", transactions},
	}
	pass, fail := 0, 0
	for _, c := range cases {
		if *only != "" && *only != c.name {
			continue
		}
		start := time.Now()
		detail, err := c.fn()
		if err != nil {
			fail++
			fmt.Printf("FAIL %s (%.2fs) %v\n", c.name, time.Since(start).Seconds(), err)
		} else {
			pass++
			fmt.Printf("PASS %s (%.2fs) %s\n", c.name, time.Since(start).Seconds(), detail)
		}
	}
	fmt.Printf("SUMMARY passed=%d failed=%d\n", pass, fail)
	if fail > 0 {
		os.Exit(1)
	}
}

func dial() (*amqp.Connection, error) {
	return amqp.DialConfig("amqp://guest:guest@"+*addr+"/",
		amqp.Config{Heartbeat: 0, Locale: "en_US"})
}

func withConn(fn func(*amqp.Connection, *amqp.Channel) (string, error)) (string, error) {
	conn, err := dial()
	if err != nil {
		return "", fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return "", fmt.Errorf("channel: %w", err)
	}
	defer ch.Close()
	return fn(conn, ch)
}

func declareQueue(ch *amqp.Channel, name string) error {
	_, err := ch.QueueDeclare(name, false, false, false, false, nil)
	return err
}

func publish(ch *amqp.Channel, exchange, key, body string) error {
	return ch.Publish(exchange, key, false, false,
		amqp.Publishing{ContentType: "text/plain", Body: []byte(body)})
}

func recvOne(msgs <-chan amqp.Delivery, timeout time.Duration) (amqp.Delivery, error) {
	select {
	case m, ok := <-msgs:
		if !ok {
			return amqp.Delivery{}, errors.New("delivery channel closed")
		}
		return m, nil
	case <-time.After(timeout):
		return amqp.Delivery{}, errors.New("timeout waiting for delivery")
	}
}

func expectNoDelivery(msgs <-chan amqp.Delivery, timeout time.Duration, why string) error {
	select {
	case m, ok := <-msgs:
		if !ok {
			return nil
		}
		return fmt.Errorf("%s: unexpected delivery %q", why, m.Body)
	case <-time.After(timeout):
		return nil
	}
}

func connect() (string, error) {
	return withConn(func(conn *amqp.Connection, ch *amqp.Channel) (string, error) {
		if conn.IsClosed() {
			return "", errors.New("connection closed right after dial")
		}
		return fmt.Sprintf(`{"connected":true,"channel":%v}`, !ch.IsClosed()), nil
	})
}

func pubsub() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := ch.ExchangeDeclare("compat.direct", "direct", false, false, false, false, nil); err != nil {
			return "", fmt.Errorf("exchange: %w", err)
		}
		if err := declareQueue(ch, "compat.q"); err != nil {
			return "", fmt.Errorf("queue: %w", err)
		}
		if err := ch.QueueBind("compat.q", "rk", "compat.direct", false, nil); err != nil {
			return "", fmt.Errorf("bind: %w", err)
		}
		msgs, err := ch.Consume("compat.q", "", false, false, false, false, nil)
		if err != nil {
			return "", fmt.Errorf("consume: %w", err)
		}
		if err := publish(ch, "compat.direct", "rk", "hello-amqp"); err != nil {
			return "", fmt.Errorf("publish: %w", err)
		}
		m, err := recvOne(msgs, 5*time.Second)
		if err != nil {
			return "", err
		}
		if string(m.Body) != "hello-amqp" {
			return "", fmt.Errorf("body %q", m.Body)
		}
		if err := m.Ack(false); err != nil {
			return "", fmt.Errorf("ack: %w", err)
		}
		return fmt.Sprintf(`{"body":%q}`, m.Body), nil
	})
}

func directRouting() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := ch.ExchangeDeclare("compat.rr", "direct", false, false, false, false, nil); err != nil {
			return "", err
		}
		if err := declareQueue(ch, "compat.rr.hit"); err != nil {
			return "", err
		}
		if err := declareQueue(ch, "compat.rr.miss"); err != nil {
			return "", err
		}
		if err := ch.QueueBind("compat.rr.hit", "yes", "compat.rr", false, nil); err != nil {
			return "", err
		}
		if err := ch.QueueBind("compat.rr.miss", "no", "compat.rr", false, nil); err != nil {
			return "", err
		}
		hit, err := ch.Consume("compat.rr.hit", "", true, false, false, false, nil)
		if err != nil {
			return "", err
		}
		miss, err := ch.Consume("compat.rr.miss", "", true, false, false, false, nil)
		if err != nil {
			return "", err
		}
		if err := publish(ch, "compat.rr", "yes", "direct-hit"); err != nil {
			return "", err
		}
		m, err := recvOne(hit, 5*time.Second)
		if err != nil || string(m.Body) != "direct-hit" {
			return "", fmt.Errorf("hit: %v %q", err, m.Body)
		}
		if err := expectNoDelivery(miss, 600*time.Millisecond, "routing key mismatch"); err != nil {
			return "", err
		}
		return `{"matched":"yes","unmatched":"no"}`, nil
	})
}

func fanoutRouting() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := ch.ExchangeDeclare("compat.fanout", "fanout", false, false, false, false, nil); err != nil {
			return "", err
		}
		var chans []<-chan amqp.Delivery
		for _, q := range []string{"compat.fanout.a", "compat.fanout.b", "compat.fanout.c"} {
			if err := declareQueue(ch, q); err != nil {
				return "", err
			}
			if err := ch.QueueBind(q, "", "compat.fanout", false, nil); err != nil {
				return "", err
			}
			msgs, err := ch.Consume(q, "", true, false, false, false, nil)
			if err != nil {
				return "", err
			}
			chans = append(chans, msgs)
		}
		if err := publish(ch, "compat.fanout", "ignored-key", "fanout-body"); err != nil {
			return "", err
		}
		for i, msgs := range chans {
			m, err := recvOne(msgs, 5*time.Second)
			if err != nil {
				return "", fmt.Errorf("queue %d: %w", i, err)
			}
			if string(m.Body) != "fanout-body" {
				return "", fmt.Errorf("queue %d body %q", i, m.Body)
			}
		}
		return `{"queues_fanned":3}`, nil
	})
}

func topicRouting() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := ch.ExchangeDeclare("compat.topic", "topic", false, false, false, false, nil); err != nil {
			return "", err
		}
		if err := declareQueue(ch, "compat.topic.star"); err != nil {
			return "", err
		}
		if err := declareQueue(ch, "compat.topic.hash"); err != nil {
			return "", err
		}
		if err := ch.QueueBind("compat.topic.star", "stock.*", "compat.topic", false, nil); err != nil {
			return "", err
		}
		if err := ch.QueueBind("compat.topic.hash", "stock.#", "compat.topic", false, nil); err != nil {
			return "", err
		}
		star, err := ch.Consume("compat.topic.star", "", true, false, false, false, nil)
		if err != nil {
			return "", err
		}
		hash, err := ch.Consume("compat.topic.hash", "", true, false, false, false, nil)
		if err != nil {
			return "", err
		}

		if err := publish(ch, "compat.topic", "stock.usd", "one-word"); err != nil {
			return "", err
		}
		if m, err := recvOne(star, 5*time.Second); err != nil || string(m.Body) != "one-word" {
			return "", fmt.Errorf("star one word: %v %q", err, m.Body)
		}
		if m, err := recvOne(hash, 5*time.Second); err != nil || string(m.Body) != "one-word" {
			return "", fmt.Errorf("hash one word: %v %q", err, m.Body)
		}

		if err := publish(ch, "compat.topic", "stock.usd.nyse", "two-words"); err != nil {
			return "", err
		}
		if err := expectNoDelivery(star, 600*time.Millisecond, "topic * must match one word"); err != nil {
			return "", err
		}
		if m, err := recvOne(hash, 5*time.Second); err != nil || string(m.Body) != "two-words" {
			return "", fmt.Errorf("hash two words: %v %q", err, m.Body)
		}
		return `{"star":"one-word","hash":"rest"}`, nil
	})
}

func headersRouting() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		const exchange = "compat.headers"
		if err := ch.ExchangeDeclare(exchange, "headers", false, false, false, false, nil); err != nil {
			return "", err
		}
		bindings := []struct {
			queue string
			args  amqp.Table
		}{
			{"compat.headers.all", amqp.Table{"x-match": "all", "color": "green", "size": int32(1)}},
			{"compat.headers.any", amqp.Table{"x-match": "any", "color": "green", "size": int32(2)}},
			{"compat.headers.miss", amqp.Table{"x-match": "all", "color": "purple"}},
		}
		consumers := make(map[string]<-chan amqp.Delivery)
		for _, binding := range bindings {
			if err := declareQueue(ch, binding.queue); err != nil {
				return "", err
			}
			if err := ch.QueueBind(binding.queue, "ignored", exchange, false, binding.args); err != nil {
				return "", err
			}
			msgs, err := ch.Consume(binding.queue, "", true, false, false, false, nil)
			if err != nil {
				return "", err
			}
			consumers[binding.queue] = msgs
		}

		if err := ch.Publish(exchange, "ignored", false, false, amqp.Publishing{
			ContentType: "text/plain",
			Headers:     amqp.Table{"color": "green", "size": int32(1)},
			Body:        []byte("all-and-any"),
		}); err != nil {
			return "", err
		}
		for _, queue := range []string{"compat.headers.all", "compat.headers.any"} {
			m, err := recvOne(consumers[queue], 5*time.Second)
			if err != nil || string(m.Body) != "all-and-any" {
				return "", fmt.Errorf("%s: %v %q", queue, err, m.Body)
			}
		}
		if err := expectNoDelivery(consumers["compat.headers.miss"], 600*time.Millisecond,
			"headers all mismatch"); err != nil {
			return "", err
		}

		if err := ch.Publish(exchange, "different", false, false, amqp.Publishing{
			ContentType: "application/json",
			Headers:     amqp.Table{"color": "blue", "size": int32(2)},
			Body:        []byte("any-only"),
		}); err != nil {
			return "", err
		}
		if err := expectNoDelivery(consumers["compat.headers.all"], 600*time.Millisecond,
			"headers all partial match"); err != nil {
			return "", err
		}
		m, err := recvOne(consumers["compat.headers.any"], 5*time.Second)
		if err != nil || string(m.Body) != "any-only" {
			return "", fmt.Errorf("headers any: %v %q", err, m.Body)
		}
		return `{"all":true,"any":true,"binding_args":true}`, nil
	})
}

func publishMissingExchange() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		closed := make(chan *amqp.Error, 1)
		ch.NotifyClose(closed)
		_ = publish(ch, "compat.missing.publish.exchange", "key", "body")
		var err error
		select {
		case err = <-closed:
		case <-time.After(5 * time.Second):
			return "", errors.New("timeout waiting for missing-exchange channel close")
		}
		var channelErr *amqp.Error
		if !errors.As(err, &channelErr) || channelErr.Code != 404 {
			return "", fmt.Errorf("expected NOT_FOUND channel error 404, got %v", err)
		}
		return `{"code":404,"channel_closed":true}`, nil
	})
}

func competingConsumers() (string, error) {
	conn, err := dial()
	if err != nil {
		return "", err
	}
	defer conn.Close()
	if err := declareQueue(ch0(conn), "compat.compete"); err != nil {
		return "", err
	}
	a, err := conn.Channel()
	if err != nil {
		return "", err
	}
	defer a.Close()
	b, err := conn.Channel()
	if err != nil {
		return "", err
	}
	defer b.Close()

	ma, err := a.Consume("compat.compete", "", false, false, false, false, nil)
	if err != nil {
		return "", err
	}
	mb, err := b.Consume("compat.compete", "", false, false, false, false, nil)
	if err != nil {
		return "", err
	}

	pub, err := conn.Channel()
	if err != nil {
		return "", err
	}
	defer pub.Close()
	const n = 10
	for i := 0; i < n; i++ {
		if err := publish(pub, "", "compat.compete", fmt.Sprintf("%d", i)); err != nil {
			return "", err
		}
	}

	seen := map[string]int{}
	deadline := time.Now().Add(10 * time.Second)
	for len(seen) < n {
		if time.Now().After(deadline) {
			return "", fmt.Errorf("got %d/%d: %v", len(seen), n, keys(seen))
		}
		got := false
		select {
		case m := <-ma:
			seen[string(m.Body)]++
			_ = m.Ack(false)
			got = true
		case m := <-mb:
			seen[string(m.Body)]++
			_ = m.Ack(false)
			got = true
		case <-time.After(100 * time.Millisecond):
		}
		_ = got
	}
	for k, v := range seen {
		if v != 1 {
			return "", fmt.Errorf("message %s delivered %d times", k, v)
		}
	}
	return fmt.Sprintf(`{"delivered_once":%d}`, n), nil
}

func ch0(conn *amqp.Connection) *amqp.Channel {
	ch, err := conn.Channel()
	if err != nil {
		return nil
	}
	return ch
}

func manualAck() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := declareQueue(ch, "compat.ack"); err != nil {
			return "", err
		}
		msgs, err := ch.Consume("compat.ack", "", false, false, false, false, nil)
		if err != nil {
			return "", err
		}
		if err := publish(ch, "", "compat.ack", "ack-me"); err != nil {
			return "", err
		}
		m, err := recvOne(msgs, 5*time.Second)
		if err != nil {
			return "", err
		}
		if err := m.Ack(false); err != nil {
			return "", err
		}
		if err := expectNoDelivery(msgs, 700*time.Millisecond, "acked message redelivered"); err != nil {
			return "", err
		}
		return `{"acked":true,"redelivered":false}`, nil
	})
}

func nackRequeue() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := declareQueue(ch, "compat.nack"); err != nil {
			return "", err
		}
		msgs, err := ch.Consume("compat.nack", "", false, false, false, false, nil)
		if err != nil {
			return "", err
		}
		if err := publish(ch, "", "compat.nack", "retry-me"); err != nil {
			return "", err
		}
		first, err := recvOne(msgs, 5*time.Second)
		if err != nil {
			return "", err
		}
		if err := first.Nack(false, true); err != nil {
			return "", fmt.Errorf("nack: %w", err)
		}
		second, err := recvOne(msgs, 5*time.Second)
		if err != nil {
			return "", fmt.Errorf("requeue: %w", err)
		}
		if string(second.Body) != "retry-me" {
			return "", fmt.Errorf("redelivery body %q", second.Body)
		}
		if err := second.Ack(false); err != nil {
			return "", err
		}
		return `{"nack":"requeued","redelivered":true}`, nil
	})
}

func unbind() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := ch.ExchangeDeclare("compat.unbind", "direct", false, false, false, false, nil); err != nil {
			return "", err
		}
		if err := declareQueue(ch, "compat.unbind.q"); err != nil {
			return "", err
		}
		if err := ch.QueueBind("compat.unbind.q", "k", "compat.unbind", false, nil); err != nil {
			return "", err
		}
		msgs, err := ch.Consume("compat.unbind.q", "", true, false, false, false, nil)
		if err != nil {
			return "", err
		}
		if err := publish(ch, "compat.unbind", "k", "before"); err != nil {
			return "", err
		}
		if m, err := recvOne(msgs, 5*time.Second); err != nil || string(m.Body) != "before" {
			return "", fmt.Errorf("before unbind: %v %q", err, m.Body)
		}
		if err := ch.QueueUnbind("compat.unbind.q", "k", "compat.unbind", nil); err != nil {
			return "", fmt.Errorf("unbind: %w", err)
		}
		if err := publish(ch, "compat.unbind", "k", "after"); err != nil {
			return "", err
		}
		if err := expectNoDelivery(msgs, 700*time.Millisecond, "delivery after unbind"); err != nil {
			return "", err
		}
		return `{"before":"delivered","after":"none"}`, nil
	})
}

func queueDelete() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := declareQueue(ch, "compat.delete"); err != nil {
			return "", err
		}
		n, err := ch.QueueDelete("compat.delete", false, false, false)
		if err != nil {
			return "", fmt.Errorf("delete: %w", err)
		}
		if _, err := ch.QueueDeclarePassive("compat.delete", false, false, false, false, nil); err == nil {
			return "", errors.New("passive declare succeeded after delete")
		}
		return fmt.Sprintf(`{"deleted":true,"messages":%d}`, n), nil
	})
}

func passiveMissing() (string, error) {
	conn, err := dial()
	if err != nil {
		return "", err
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return "", err
	}
	err = ch.ExchangeDeclarePassive("compat.missing.exchange", "direct", false, false, false, false, nil)
	if err == nil {
		return "", errors.New("passive exchange declare of a missing exchange succeeded")
	}
	_ = ch

	ch2, err := conn.Channel()
	if err != nil {
		return "", err
	}
	_, err = ch2.QueueDeclarePassive("compat.missing.queue", false, false, false, false, nil)
	if err == nil {
		return "", errors.New("passive queue declare of a missing queue succeeded")
	}
	return `{"missing_exchange":"channel-error","missing_queue":"channel-error"}`, nil
}

func prefetchQos() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		if err := declareQueue(ch, "compat.qos"); err != nil {
			return "", err
		}
		if err := ch.Qos(1, 0, false); err != nil {
			return "", fmt.Errorf("qos: %w", err)
		}
		msgs, err := ch.Consume("compat.qos", "", false, false, false, false, nil)
		if err != nil {
			return "", err
		}
		for i := 0; i < 3; i++ {
			if err := publish(ch, "", "compat.qos", fmt.Sprintf("q%d", i)); err != nil {
				return "", err
			}
		}
		first, err := recvOne(msgs, 5*time.Second)
		if err != nil {
			return "", err
		}
		// With prefetch=1 and no ack yet, a second delivery must not arrive.
		if err := expectNoDelivery(msgs, 700*time.Millisecond, "prefetch=1 allowed more than one unacked"); err != nil {
			return "", err
		}
		if err := first.Ack(false); err != nil {
			return "", err
		}
		if _, err := recvOne(msgs, 5*time.Second); err != nil {
			return "", fmt.Errorf("after ack: %w", err)
		}
		return `{"prefetch":1,"unacked":"one-at-a-time"}`, nil
	})
}

func multiChannel() (string, error) {
	conn, err := dial()
	if err != nil {
		return "", err
	}
	defer conn.Close()
	a, err := conn.Channel()
	if err != nil {
		return "", err
	}
	defer a.Close()
	b, err := conn.Channel()
	if err != nil {
		return "", err
	}
	defer b.Close()

	if err := declareQueue(a, "compat.mc.a"); err != nil {
		return "", err
	}
	if err := declareQueue(b, "compat.mc.b"); err != nil {
		return "", err
	}
	ma, err := a.Consume("compat.mc.a", "", true, false, false, false, nil)
	if err != nil {
		return "", err
	}
	mb, err := b.Consume("compat.mc.b", "", true, false, false, false, nil)
	if err != nil {
		return "", err
	}
	// Interleave publishes across two channels.
	if err := publish(a, "", "compat.mc.a", "via-a"); err != nil {
		return "", err
	}
	if err := publish(b, "", "compat.mc.b", "via-b"); err != nil {
		return "", err
	}
	if m, err := recvOne(ma, 5*time.Second); err != nil || string(m.Body) != "via-a" {
		return "", fmt.Errorf("channel a: %v %q", err, m.Body)
	}
	if m, err := recvOne(mb, 5*time.Second); err != nil || string(m.Body) != "via-b" {
		return "", fmt.Errorf("channel b: %v %q", err, m.Body)
	}
	return `{"channels":2,"isolated":true}`, nil
}

// RQ-01: messages published to a queue before any consumer joins stay
// readable -- 100 published first, then one consumer must receive all 100 in
// publish order.
func backlogBeforeConsume() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		const q = "compat.backlog"
		if err := declareQueue(ch, q); err != nil {
			return "", err
		}
		const n = 100
		want := make([]string, 0, n)
		for i := 1; i <= n; i++ {
			b := fmt.Sprintf("backlog-%03d", i)
			if err := publish(ch, "", q, b); err != nil {
				return "", err
			}
			want = append(want, b)
		}
		msgs, err := ch.Consume(q, "late", false, false, false, false, nil)
		if err != nil {
			return "", err
		}
		got := make([]string, 0, n)
		for i := 0; i < n; i++ {
			m, err := recvOne(msgs, 5*time.Second)
			if err != nil {
				return "", err
			}
			got = append(got, string(m.Body))
			if err := m.Ack(false); err != nil {
				return "", err
			}
		}
		if !reflect.DeepEqual(want, got) {
			return "", fmt.Errorf("backlog mismatch: got %d messages, first divergence at %v",
				len(got), firstDiff(want, got))
		}
		return `{"backlog":100,"in_order":true}`, nil
	})
}

// RQ-12: purge counts ready messages while a held delivery tag remains ACKable.
func purgeCounts() (string, error) {
	return withConn(func(conn *amqp.Connection, ch *amqp.Channel) (string, error) {
		const q = "compat.purge"
		if err := declareQueue(ch, q); err != nil {
			return "", fmt.Errorf("queue: %w", err)
		}
		if err := publish(ch, "", q, "held"); err != nil {
			return "", fmt.Errorf("publish held: %w", err)
		}
		held, ok, err := ch.Get(q, false)
		if err != nil || !ok || string(held.Body) != "held" {
			return "", fmt.Errorf("get held: ok=%v err=%v body=%q", ok, err, held.Body)
		}
		for _, body := range []string{"ready-1", "ready-2"} {
			if err := publish(ch, "", q, body); err != nil {
				return "", fmt.Errorf("publish %s: %w", body, err)
			}
		}
		info, err := ch.QueueDeclarePassive(q, false, false, false, false, nil)
		if err != nil {
			return "", fmt.Errorf("passive count: %w", err)
		}
		if info.Messages != 2 {
			return "", fmt.Errorf("declare ready count=%d, want 2", info.Messages)
		}
		n, err := ch.QueuePurge(q, false)
		if err != nil {
			return "", fmt.Errorf("purge: %w", err)
		}
		if n != 2 {
			return "", fmt.Errorf("purge count=%d, want 2", n)
		}
		// The pre-purge delivery tag must still ACK successfully.
		if err := held.Ack(false); err != nil {
			return "", fmt.Errorf("ack pre-purge delivery: %w", err)
		}
		if m, ok, err := ch.Get(q, false); err != nil || ok {
			return "", fmt.Errorf("purged message survived: ok=%v err=%v body=%q", ok, err, m.Body)
		}
		n, err = ch.QueuePurge(q, false)
		if err != nil || n != 0 {
			return "", fmt.Errorf("empty purge: n=%d err=%v", n, err)
		}
		// no-wait is silent; the following waiting purge is the wire barrier.
		if _, err := ch.QueuePurge(q, true); err != nil {
			return "", fmt.Errorf("no-wait purge: %w", err)
		}
		if n, err := ch.QueuePurge(q, false); err != nil || n != 0 {
			return "", fmt.Errorf("post no-wait purge: n=%d err=%v", n, err)
		}
		if err := publish(ch, "", q, "fresh"); err != nil {
			return "", fmt.Errorf("publish fresh: %w", err)
		}
		fresh, ok, err := ch.Get(q, false)
		if err != nil || !ok || string(fresh.Body) != "fresh" {
			return "", fmt.Errorf("get fresh: ok=%v err=%v body=%q", ok, err, fresh.Body)
		}
		if err := fresh.Ack(false); err != nil {
			return "", fmt.Errorf("ack fresh: %w", err)
		}
		// Missing queues close the channel with 404. A no-wait call has no
		// synchronous reply, so observe that close through NotifyClose.
		for _, noWait := range []bool{false, true} {
			missing, err := conn.Channel()
			if err != nil {
				return "", fmt.Errorf("missing channel: %w", err)
			}
			closed := missing.NotifyClose(make(chan *amqp.Error, 1))
			_, err = missing.QueuePurge("compat.purge.missing", noWait)
			if noWait && err == nil {
				select {
				case closeErr := <-closed:
					err = closeErr
				case <-time.After(5 * time.Second):
					err = errors.New("timeout waiting for missing-queue channel close")
				}
			}
			_ = missing.Close()
			var ae *amqp.Error
			if !errors.As(err, &ae) || ae.Code != 404 {
				return "", fmt.Errorf("missing purge noWait=%v: err=%v, want 404", noWait, err)
			}
		}
		return `{"purged":2,"empty":0,"unacked_tag":"ackable","missing":"404"}`, nil
	})
}

func topologyFlags() (string, error) {
	a, err := dial()
	if err != nil {
		return "", err
	}
	defer a.Close()
	b, err := dial()
	if err != nil {
		return "", err
	}
	defer b.Close()

	chA, err := a.Channel()
	if err != nil {
		return "", err
	}
	const exchange = "compat.flags.exchange"
	const queue = "compat.flags.queue"
	if err := chA.ExchangeDeclare(exchange, "direct", false, false, false, false, nil); err != nil {
		return "", fmt.Errorf("declare exchange: %w", err)
	}
	if _, err := chA.QueueDeclare(queue, false, true, false, false, nil); err != nil {
		return "", fmt.Errorf("declare auto-delete queue: %w", err)
	}
	if err := chA.QueueBind(queue, "key", exchange, false, nil); err != nil {
		return "", fmt.Errorf("bind: %w", err)
	}

	chB, err := b.Channel()
	if err != nil {
		return "", err
	}
	info, err := chB.QueueDeclarePassive(queue, false, true, false, false, nil)
	if err != nil || info.Consumers != 0 {
		return "", fmt.Errorf("initial passive declare: count=%d err=%v", info.Consumers, err)
	}
	msgs, err := chA.Consume(queue, "owner", false, false, false, false, nil)
	if err != nil {
		return "", fmt.Errorf("consume: %w", err)
	}

	chC, err := b.Channel()
	if err != nil {
		return "", err
	}
	info, err = chC.QueueDeclarePassive(queue, false, false, true, false, nil)
	if err != nil || info.Consumers != 1 {
		return "", fmt.Errorf("cross-connection passive declare: count=%d err=%v", info.Consumers, err)
	}
	if err := chC.ExchangeDelete(exchange, true, false); err == nil {
		return "", errors.New("exchange delete with if-unused=true ignored bindings")
	}

	chC, err = b.Channel()
	if err != nil {
		return "", err
	}
	if _, err := chC.QueueDelete(queue, true, false, false); err == nil {
		return "", errors.New("queue delete with if-unused=true ignored consumers")
	}

	chC, err = b.Channel()
	if err != nil {
		return "", err
	}
	if _, err := chC.QueueDeclare(queue, false, false, false, false, nil); err == nil {
		return "", errors.New("queue redeclare ignored auto-delete mismatch")
	}

	chC, err = b.Channel()
	if err != nil {
		return "", err
	}
	const internal = "compat.flags.internal"
	if err := chC.ExchangeDeclare(internal, "direct", false, false, true, false, nil); err != nil {
		return "", fmt.Errorf("declare internal exchange: %w", err)
	}
	closed := chC.NotifyClose(make(chan *amqp.Error, 1))
	_ = publish(chC, internal, "key", "blocked")
	select {
	case closeErr := <-closed:
		var ae *amqp.Error
		if closeErr == nil || !errors.As(closeErr, &ae) || ae.Code != 403 {
			return "", fmt.Errorf("internal publish close: %v", closeErr)
		}
	case <-time.After(5 * time.Second):
		return "", errors.New("timeout waiting for internal exchange rejection")
	}

	if err := chA.Cancel("owner", false); err != nil {
		return "", fmt.Errorf("cancel: %w", err)
	}
	_ = msgs
	if err := waitQueueAbsent(b, queue, false); err != nil {
		return "", err
	}
	return `{"global_consumers":true,"if_unused":true,"equivalence":true,"auto_delete":true}`, nil
}

func exclusiveTopology() (string, error) {
	owner, err := dial()
	if err != nil {
		return "", err
	}
	defer owner.Close()
	other, err := dial()
	if err != nil {
		return "", err
	}
	defer other.Close()

	ch, err := owner.Channel()
	if err != nil {
		return "", err
	}
	const queue = "compat.exclusive.queue"
	if _, err := ch.QueueDeclare(queue, false, false, true, false, nil); err != nil {
		return "", fmt.Errorf("declare exclusive queue: %w", err)
	}

	otherCh, err := other.Channel()
	if err != nil {
		return "", err
	}
	if _, err := otherCh.QueueDeclarePassive(queue, false, true, false, false, nil); err == nil {
		return "", errors.New("another connection declared an exclusive queue")
	}

	if _, err := ch.Consume(queue, "exclusive", false, true, false, false, nil); err != nil {
		return "", fmt.Errorf("exclusive consume: %w", err)
	}
	consumerCh, err := other.Channel()
	if err != nil {
		return "", err
	}
	if _, err := consumerCh.Consume(queue, "competitor", false, false, false, false, nil); err == nil {
		return "", errors.New("another connection consumed from an exclusive queue")
	}

	if err := owner.Close(); err != nil {
		return "", fmt.Errorf("close owner: %w", err)
	}
	if err := waitQueueAbsent(other, queue, true); err != nil {
		return "", err
	}
	return `{"queue_owner":true,"consume_exclusive":true,"connection_cleanup":true}`, nil
}

func queueDeleteCancelsConsumer() (string, error) {
	consumer, err := dial()
	if err != nil {
		return "", err
	}
	defer consumer.Close()
	deleter, err := dial()
	if err != nil {
		return "", err
	}
	defer deleter.Close()

	consumerCh, err := consumer.Channel()
	if err != nil {
		return "", err
	}
	const queue = "compat.delete.consumer"
	if err := declareQueue(consumerCh, queue); err != nil {
		return "", err
	}
	_, err = consumerCh.Consume(queue, "remote", false, false, false, false, nil)
	if err != nil {
		return "", fmt.Errorf("consume: %w", err)
	}
	closed := consumerCh.NotifyClose(make(chan *amqp.Error, 1))
	cancels := consumerCh.NotifyCancel(make(chan string, 1))
	deleteCh, err := deleter.Channel()
	if err != nil {
		return "", err
	}
	if _, err := deleteCh.QueueDelete(queue, false, false, false); err != nil {
		return "", fmt.Errorf("delete: %w", err)
	}
	select {
	case tag := <-cancels:
		if tag != "remote" {
			return "", fmt.Errorf("unexpected cancelled consumer tag %q", tag)
		}
	case <-time.After(5 * time.Second):
		return "", errors.New("timeout waiting for broker basic.cancel")
	}
	if consumerCh.IsClosed() {
		select {
		case closeErr := <-closed:
			return "", fmt.Errorf("queue deletion closed the consumer channel: %v", closeErr)
		default:
			return "", errors.New("queue deletion closed the consumer channel")
		}
	}
	if err := waitQueueAbsent(consumer, queue, false); err != nil {
		return "", err
	}
	return `{"basic_cancel":true,"consumer_channel":"open"}`, nil
}

func exchangeAutoDelete() (string, error) {
	return withConn(func(conn *amqp.Connection, ch *amqp.Channel) (string, error) {
		const exchange = "compat.auto.exchange"
		const queue = "compat.auto.queue"
		if err := ch.ExchangeDeclare(exchange, "direct", false, true, false, false, nil); err != nil {
			return "", fmt.Errorf("declare auto-delete exchange: %w", err)
		}
		defer ch.QueueDelete(queue, false, false, false)
		if err := declareQueue(ch, queue); err != nil {
			return "", fmt.Errorf("queue: %w", err)
		}
		if err := ch.QueueBind(queue, "key", exchange, false, nil); err != nil {
			return "", fmt.Errorf("bind: %w", err)
		}
		if err := ch.QueueUnbind(queue, "key", exchange, nil); err != nil {
			return "", fmt.Errorf("unbind: %w", err)
		}
		check, err := conn.Channel()
		if err != nil {
			return "", err
		}
		defer check.Close()
		if err := check.ExchangeDeclarePassive(exchange, "direct", false, true, false, false, nil); err == nil {
			return "", errors.New("auto-delete exchange survived its final unbind")
		} else {
			var ae *amqp.Error
			if !errors.As(err, &ae) || ae.Code != 404 {
				return "", fmt.Errorf("passive declare: %w", err)
			}
		}
		return `{"final_unbind":"deleted","passive":"404"}`, nil
	})
}

func noLocal() (string, error) {
	selfConn, err := dial()
	if err != nil {
		return "", err
	}
	defer selfConn.Close()
	otherConn, err := dial()
	if err != nil {
		return "", err
	}
	defer otherConn.Close()
	selfCh, err := selfConn.Channel()
	if err != nil {
		return "", err
	}
	defer selfCh.Close()
	otherCh, err := otherConn.Channel()
	if err != nil {
		return "", err
	}
	defer otherCh.Close()
	const queue = "compat.no.local"
	defer selfCh.QueueDelete(queue, false, false, false)
	if err := declareQueue(selfCh, queue); err != nil {
		return "", fmt.Errorf("queue: %w", err)
	}
	selfMsgs, err := selfCh.Consume(queue, "self", true, false, true, false, nil)
	if err != nil {
		return "", fmt.Errorf("no-local consume: %w", err)
	}
	otherMsgs, err := otherCh.Consume(queue, "other", false, false, false, false, nil)
	if err != nil {
		return "", fmt.Errorf("other consume: %w", err)
	}
	for _, body := range []string{"own-1", "own-2"} {
		if err := publish(selfCh, "", queue, body); err != nil {
			return "", fmt.Errorf("publish %s: %w", body, err)
		}
		delivery, err := recvOne(otherMsgs, 5*time.Second)
		if err != nil {
			return "", fmt.Errorf("receive %s: %w", body, err)
		}
		if string(delivery.Body) != body || delivery.Redelivered {
			return "", fmt.Errorf("delivery body=%q redelivered=%v", delivery.Body, delivery.Redelivered)
		}
		if err := delivery.Ack(false); err != nil {
			return "", fmt.Errorf("ack %s: %w", body, err)
		}
		if err := expectNoDelivery(selfMsgs, 150*time.Millisecond, body); err != nil {
			return "", err
		}
	}
	return `{"same_connection":"suppressed","other_connection":"delivered","redelivered":false}`, nil
}

func transactions() (string, error) {
	return withConn(func(_ *amqp.Connection, ch *amqp.Channel) (string, error) {
		const q = "compat.transactions"
		if err := declareQueue(ch, q); err != nil {
			return "", fmt.Errorf("queue: %w", err)
		}
		if err := ch.Tx(); err != nil {
			return "", fmt.Errorf("tx select: %w", err)
		}
		if err := publish(ch, "", q, "committed"); err != nil {
			return "", fmt.Errorf("publish committed: %w", err)
		}
		if m, ok, err := ch.Get(q, false); err != nil || ok {
			return "", fmt.Errorf("uncommitted publish visible: ok=%v err=%v body=%q", ok, err, m.Body)
		}
		if err := ch.TxCommit(); err != nil {
			return "", fmt.Errorf("tx commit: %w", err)
		}
		committed, ok, err := ch.Get(q, false)
		if err != nil || !ok || string(committed.Body) != "committed" {
			return "", fmt.Errorf("get committed: ok=%v err=%v body=%q", ok, err, committed.Body)
		}
		if err := committed.Ack(false); err != nil {
			return "", fmt.Errorf("ack committed: %w", err)
		}
		if err := ch.TxCommit(); err != nil {
			return "", fmt.Errorf("commit ack: %w", err)
		}
		if err := publish(ch, "", q, "discarded"); err != nil {
			return "", fmt.Errorf("publish discarded: %w", err)
		}
		if err := ch.TxRollback(); err != nil {
			return "", fmt.Errorf("tx rollback: %w", err)
		}
		if m, ok, err := ch.Get(q, false); err != nil || ok {
			return "", fmt.Errorf("rolled-back publish visible: ok=%v err=%v body=%q", ok, err, m.Body)
		}
		if err := publish(ch, "", q, "after-rollback"); err != nil {
			return "", fmt.Errorf("publish after rollback: %w", err)
		}
		if err := ch.TxCommit(); err != nil {
			return "", fmt.Errorf("commit after rollback: %w", err)
		}
		after, ok, err := ch.Get(q, false)
		if err != nil || !ok || string(after.Body) != "after-rollback" {
			return "", fmt.Errorf("get after rollback: ok=%v err=%v body=%q", ok, err, after.Body)
		}
		if err := after.Ack(false); err != nil {
			return "", fmt.Errorf("ack after rollback: %w", err)
		}
		if err := ch.TxCommit(); err != nil {
			return "", fmt.Errorf("commit final ack: %w", err)
		}
		return `{"commit_visible":true,"rollback_discarded":true,"tx_mode_persists":true}`, nil
	})
}

func waitQueueAbsent(conn *amqp.Connection, name string, allowInaccessible bool) error {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ch, err := conn.Channel()
		if err != nil {
			return fmt.Errorf("passive channel: %w", err)
		}
		_, err = ch.QueueDeclarePassive(name, false, false, false, false, nil)
		_ = ch.Close()
		if err != nil {
			var ae *amqp.Error
			if !errors.As(err, &ae) {
				return fmt.Errorf("passive declare: %w", err)
			}
			if ae.Code == 404 {
				return nil
			}
			if !allowInaccessible || ae.Code != 403 {
				return fmt.Errorf("queue %q still exists or is inaccessible: %w", name, err)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("queue %q still exists", name)
}

func firstDiff(want, got []string) int {
	n := len(want)
	if len(got) < n {
		n = len(got)
	}
	for i := 0; i < n; i++ {
		if want[i] != got[i] {
			return i
		}
	}
	return n
}

func keys(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

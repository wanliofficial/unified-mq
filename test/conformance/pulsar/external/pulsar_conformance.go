// External conformance driver: drive a real UnifiedMQ Pulsar listener with the
// official Apache pulsar-client-go library.
//
// This is the second, independent client family for `docs/protocol-compatibility.md'
// §4.9: S5 cross-checked the Java client (`PulsarCompat.java', 8 cases); this
// program exercises the same published contract through `pulsar-client-go'.
// It never speaks the wire protocol by hand.
//
// Usage (the CT suite supplies the address and picks one case):
//
//	go run . --service-url pulsar://127.0.0.1:PORT --case produce_consume
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

type caseFn func(addr string) (string, error)

var registry = []struct {
	name string
	fn   caseFn
}{
	{"produce_consume", produceConsume},
	{"properties", properties},
	{"key_roundtrip", keyRoundtrip},
	{"batch_ten", batchTen},
	{"single_message_batch_framing", singleMessageBatchFraming},
	{"delivery_order", deliveryOrder},
	{"ack_then_no_redelivery", ackThenNoRedelivery},
	{"redelivery_after_close", redeliveryAfterClose},
	{"two_subscriptions_each_receive", twoSubscriptionsEachReceive},
	{"explicit_producer_name", explicitProducerName},
	{"seek_replays_from_latest_acked", seekReplaysFromLatestAcked},
	{"compression_is_refused", compressionIsRefused},
}

func main() {
	serviceURL := flag.String("service-url", "", "pulsar://host:port")
	only := flag.String("case", "", "run a single case")
	flag.Parse()

	if *serviceURL == "" {
		fmt.Fprintln(os.Stderr, "--service-url is required")
		os.Exit(2)
	}
	addr := strings.TrimPrefix(*serviceURL, "pulsar://")

	ran := 0
	failed := 0
	for _, c := range registry {
		if *only != "" && *only != c.name {
			continue
		}
		ran++
		start := time.Now()
		detail, err := c.fn(addr)
		elapsed := time.Since(start).Seconds()
		if err != nil {
			failed++
			fmt.Printf("FAIL %s (%.2fs) %v\n", c.name, elapsed, err)
			continue
		}
		fmt.Printf("PASS %s (%.2fs) %s\n", c.name, elapsed, detail)
	}
	if ran == 0 {
		fmt.Fprintf(os.Stderr, "unknown case %q\n", *only)
		os.Exit(2)
	}
	fmt.Printf("SUMMARY passed=%d failed=%d\n", ran-failed, failed)
	if failed > 0 {
		os.Exit(1)
	}
}

//%%%_* helpers ---------------------------------------------------------------

func client(addr string) (pulsar.Client, error) {
	return pulsar.NewClient(pulsar.ClientOptions{
		URL:               "pulsar://" + addr,
		OperationTimeout:  10 * time.Second,
		ConnectionTimeout: 10 * time.Second,
	})
}

func ctxFor(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// topicSuffix keeps topics unique per run so the driver is idempotent when it
// is pointed at a broker that outlives a single process (run.sh).
func unique(base string) string {
	return fmt.Sprintf("%s-%d", base, time.Now().UnixNano())
}

func subscriber(c pulsar.Client, topic, sub string) (pulsar.Consumer, error) {
	return c.Subscribe(pulsar.ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            sub,
		Type:                        pulsar.Exclusive,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest,
	})
}

func sendOne(ctx context.Context, c pulsar.Client, topic string, msg *pulsar.ProducerMessage) error {
	p, err := c.CreateProducer(pulsar.ProducerOptions{Topic: topic})
	if err != nil {
		return fmt.Errorf("create producer: %w", err)
	}
	defer p.Close()
	if _, err := p.Send(ctx, msg); err != nil {
		return fmt.Errorf("send: %w", err)
	}
	return nil
}

func receiveOne(ctx context.Context, c pulsar.Consumer) (pulsar.Message, error) {
	return c.Receive(ctx)
}

//%%%_* cases ----------------------------------------------------------------

func produceConsume(addr string) (string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-produce-consume")
	if err := sendOne(ctx, c, topic, &pulsar.ProducerMessage{Payload: []byte("hello-go")}); err != nil {
		return "", err
	}
	cons, err := subscriber(c, topic, "sub")
	if err != nil {
		return "", fmt.Errorf("subscribe: %w", err)
	}
	defer cons.Close()
	m, err := receiveOne(ctx, cons)
	if err != nil {
		return "", fmt.Errorf("receive: %w", err)
	}
	if got := string(m.Payload()); got != "hello-go" {
		return "", fmt.Errorf("payload %q, want %q", got, "hello-go")
	}
	cons.Ack(m)
	return `{"payload":"hello-go"}`, nil
}

func properties(addr string) (string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-properties")
	err = sendOne(ctx, c, topic, &pulsar.ProducerMessage{
		Payload:    []byte("with-props"),
		Properties: map[string]string{"k1": "v1", "k2": "v2"},
	})
	if err != nil {
		return "", err
	}
	cons, err := subscriber(c, topic, "sub")
	if err != nil {
		return "", fmt.Errorf("subscribe: %w", err)
	}
	defer cons.Close()
	m, err := receiveOne(ctx, cons)
	if err != nil {
		return "", fmt.Errorf("receive: %w", err)
	}
	props := m.Properties()
	if props["k1"] != "v1" || props["k2"] != "v2" {
		return "", fmt.Errorf("properties %v, want k1=v1 k2=v2", props)
	}
	cons.Ack(m)
	return `{"k1":"v1","k2":"v2"}`, nil
}

func keyRoundtrip(addr string) (string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-key")
	if err := sendOne(ctx, c, topic, &pulsar.ProducerMessage{
		Payload: []byte("keyed"),
		Key:     "the-key",
	}); err != nil {
		return "", err
	}
	cons, err := subscriber(c, topic, "sub")
	if err != nil {
		return "", fmt.Errorf("subscribe: %w", err)
	}
	defer cons.Close()
	m, err := receiveOne(ctx, cons)
	if err != nil {
		return "", fmt.Errorf("receive: %w", err)
	}
	if m.Key() != "the-key" {
		return "", fmt.Errorf("key %q, want %q", m.Key(), "the-key")
	}
	cons.Ack(m)
	return `{"key":"the-key"}`, nil
}

// batchTen exercises the record-batch path: the Go producer groups sends into
// one `CommandSend' with ten batched records, the broker splits them back into
// ten stored messages.
func batchTen(addr string) (string, error) {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-batch")
	p, err := c.CreateProducer(pulsar.ProducerOptions{
		Topic:                   topic,
		BatchingMaxMessages:     10,
		BatchingMaxPublishDelay: 50 * time.Millisecond,
	})
	if err != nil {
		return "", fmt.Errorf("create producer: %w", err)
	}
	defer p.Close()

	const n = 10
	for i := 0; i < n; i++ {
		p.SendAsync(ctx, &pulsar.ProducerMessage{
			Key:     fmt.Sprintf("k%d", i),
			Payload: []byte(fmt.Sprintf("v%d", i)),
		}, func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
			if err != nil {
				fmt.Printf("async send error: %v\n", err)
			}
		})
	}
	p.Flush()

	cons, err := subscriber(c, topic, "sub")
	if err != nil {
		return "", fmt.Errorf("subscribe: %w", err)
	}
	defer cons.Close()

	for i := 0; i < n; i++ {
		m, err := receiveOne(ctx, cons)
		if err != nil {
			return "", fmt.Errorf("receive %d: %w", i, err)
		}
		wantPayload := fmt.Sprintf("v%d", i)
		wantKey := fmt.Sprintf("k%d", i)
		if string(m.Payload()) != wantPayload || m.Key() != wantKey {
			return "", fmt.Errorf("record %d = (%q,%q), want (%q,%q)",
				i, m.Key(), m.Payload(), wantKey, wantPayload)
		}
		cons.Ack(m)
	}
	return fmt.Sprintf(`{"count":%d,"ordered":true}`, n), nil
}

// singleMessageBatchFraming is the regression guard for a real defect the Go
// client found: pulsar-client-go batches even a single message by default, so
// it sends `num_messages_in_batch = 1' with the payload wrapped in
// `[size][SingleMessageMetadata][payload]'. The broker used to store that
// wrapper verbatim, and every consumer then saw the metadata bytes as the
// message value.
func singleMessageBatchFraming(addr string) (string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-single-batch")
	// A one-message batch is what the client's default batching produces for a
	// single Send; make it explicit so the case cannot silently change shape.
	p, err := c.CreateProducer(pulsar.ProducerOptions{
		Topic:                   topic,
		BatchingMaxMessages:     1,
		BatchingMaxPublishDelay: 10 * time.Millisecond,
	})
	if err != nil {
		return "", fmt.Errorf("create producer: %w", err)
	}
	defer p.Close()
	const want = "framing-must-not-leak"
	if _, err := p.Send(ctx, &pulsar.ProducerMessage{Payload: []byte(want)}); err != nil {
		return "", fmt.Errorf("send: %w", err)
	}

	cons, err := subscriber(c, topic, "sub")
	if err != nil {
		return "", fmt.Errorf("subscribe: %w", err)
	}
	defer cons.Close()
	m, err := receiveOne(ctx, cons)
	if err != nil {
		return "", fmt.Errorf("receive: %w", err)
	}
	if got := string(m.Payload()); got != want {
		return "", fmt.Errorf("payload %q (%d bytes), want %q; the "+
			"single-message batch framing leaked into the value", got, len(got), want)
	}
	cons.Ack(m)
	return fmt.Sprintf(`{"bytes":%d}`, len(m.Payload())), nil
}

func deliveryOrder(addr string) (string, error) {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-order")
	p, err := c.CreateProducer(pulsar.ProducerOptions{Topic: topic})
	if err != nil {
		return "", fmt.Errorf("create producer: %w", err)
	}
	defer p.Close()
	const n = 5
	for i := 0; i < n; i++ {
		if _, err := p.Send(ctx, &pulsar.ProducerMessage{
			Payload: []byte(fmt.Sprintf("m%d", i)),
		}); err != nil {
			return "", fmt.Errorf("send %d: %w", i, err)
		}
	}

	cons, err := subscriber(c, topic, "sub")
	if err != nil {
		return "", fmt.Errorf("subscribe: %w", err)
	}
	defer cons.Close()
	for i := 0; i < n; i++ {
		m, err := receiveOne(ctx, cons)
		if err != nil {
			return "", fmt.Errorf("receive %d: %w", i, err)
		}
		if want := fmt.Sprintf("m%d", i); string(m.Payload()) != want {
			return "", fmt.Errorf("record %d = %q, want %q", i, m.Payload(), want)
		}
		cons.Ack(m)
	}
	return `{"count":5,"ordered":true}`, nil
}

func ackThenNoRedelivery(addr string) (string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-ack")
	sub := "sub"
	if err := sendOne(ctx, c, topic, &pulsar.ProducerMessage{Payload: []byte("acked")}); err != nil {
		return "", err
	}
	first, err := subscriber(c, topic, sub)
	if err != nil {
		return "", fmt.Errorf("subscribe first: %w", err)
	}
	m, err := receiveOne(ctx, first)
	if err != nil {
		return "", fmt.Errorf("receive first: %w", err)
	}
	first.Ack(m)
	first.Close()

	second, err := subscriber(c, topic, sub)
	if err != nil {
		return "", fmt.Errorf("subscribe second: %w", err)
	}
	defer second.Close()
	short, cancelShort := ctxFor(2 * time.Second)
	defer cancelShort()
	if _, err := second.Receive(short); err == nil {
		return "", errors.New("acked message was delivered again to a new consumer")
	} else if !isTimeout(err) {
		return "", fmt.Errorf("unexpected receive error: %w", err)
	}
	return `{"redelivered":false}`, nil
}

func redeliveryAfterClose(addr string) (string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-redeliver")
	sub := "sub"
	if err := sendOne(ctx, c, topic, &pulsar.ProducerMessage{Payload: []byte("unacked")}); err != nil {
		return "", err
	}
	first, err := subscriber(c, topic, sub)
	if err != nil {
		return "", fmt.Errorf("subscribe first: %w", err)
	}
	if _, err := receiveOne(ctx, first); err != nil {
		return "", fmt.Errorf("receive first: %w", err)
	}
	// Close without acknowledging: the cursor must be released and redeliver.
	first.Close()

	second, err := subscriber(c, topic, sub)
	if err != nil {
		return "", fmt.Errorf("subscribe second: %w", err)
	}
	defer second.Close()
	m, err := receiveOne(ctx, second)
	if err != nil {
		return "", fmt.Errorf("receive second: %w", err)
	}
	if string(m.Payload()) != "unacked" {
		return "", fmt.Errorf("payload %q, want %q", m.Payload(), "unacked")
	}
	if m.RedeliveryCount() == 0 {
		return "", errors.New("redelivered message reports redelivery count 0")
	}
	second.Ack(m)
	return fmt.Sprintf(`{"redelivery_count":%d}`, m.RedeliveryCount()), nil
}

func twoSubscriptionsEachReceive(addr string) (string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-fanout")
	a, err := subscriber(c, topic, "sub-a")
	if err != nil {
		return "", fmt.Errorf("subscribe a: %w", err)
	}
	defer a.Close()
	b, err := subscriber(c, topic, "sub-b")
	if err != nil {
		return "", fmt.Errorf("subscribe b: %w", err)
	}
	defer b.Close()

	if err := sendOne(ctx, c, topic, &pulsar.ProducerMessage{Payload: []byte("fan-out")}); err != nil {
		return "", err
	}
	for name, cons := range map[string]pulsar.Consumer{"a": a, "b": b} {
		m, err := receiveOne(ctx, cons)
		if err != nil {
			return "", fmt.Errorf("receive on %s: %w", name, err)
		}
		if got := string(m.Payload()); got != "fan-out" {
			return "", fmt.Errorf("%s got %q, want %q", name, got, "fan-out")
		}
		cons.Ack(m)
	}
	return `{"subscriptions":2}`, nil
}

func explicitProducerName(addr string) (string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-producer-name")
	const name = "conformance-producer"
	p, err := c.CreateProducer(pulsar.ProducerOptions{Topic: topic, Name: name})
	if err != nil {
		return "", fmt.Errorf("create producer: %w", err)
	}
	defer p.Close()
	if err := p.Flush(); err != nil {
		return "", fmt.Errorf("flush: %w", err)
	}
	if _, err := p.Send(ctx, &pulsar.ProducerMessage{Payload: []byte("named")}); err != nil {
		return "", fmt.Errorf("send: %w", err)
	}

	cons, err := subscriber(c, topic, "sub")
	if err != nil {
		return "", fmt.Errorf("subscribe: %w", err)
	}
	defer cons.Close()
	m, err := receiveOne(ctx, cons)
	if err != nil {
		return "", fmt.Errorf("receive: %w", err)
	}
	if m.ProducerName() != name {
		return "", fmt.Errorf("producer name %q, want %q", m.ProducerName(), name)
	}
	cons.Ack(m)
	return fmt.Sprintf(`{"producer_name":%q}`, name), nil
}

// seekReplaysFromLatestAcked is the Go side of the documented SEEK contract.
// The client sends `CommandSeek`; the broker resets the durable subscription
// cursor, answers SUCCESS and then sends `CommandCloseConsumer`, and the client
// resubscribes. pulsar-client-go is strict about that handshake: on Seek it
// pauses dispatch and only clears the pause in reconnectToBroker, so a broker
// that replays in-band on the same consumer leaves this client waiting
// forever.
//
// Two client details shape the assertions:
//   - `EarliestMessageID()' carries partition index -1 and this client rejects
//     it on a non-partitioned consumer, so the seek target is the first record
//     actually received.
//   - with the default `StartMessageIDInclusive = false' the client discards
//     the seek target itself after the reconnect. The case asks for inclusive
//     start so the broker's replay is observable from the target record.
func seekReplaysFromLatestAcked(addr string) (string, error) {
	ctx, cancel := ctxFor(40 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-seek")
	p, err := c.CreateProducer(pulsar.ProducerOptions{Topic: topic})
	if err != nil {
		return "", fmt.Errorf("create producer: %w", err)
	}
	const n = 3
	for i := 0; i < n; i++ {
		if _, err := p.Send(ctx, &pulsar.ProducerMessage{
			Payload: []byte(fmt.Sprintf("s%d", i)),
		}); err != nil {
			p.Close()
			return "", fmt.Errorf("send %d: %w", i, err)
		}
	}
	p.Close()

	cons, err := c.Subscribe(pulsar.ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            "sub",
		Type:                        pulsar.Exclusive,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest,
		StartMessageIDInclusive:     true,
	})
	if err != nil {
		return "", fmt.Errorf("subscribe: %w", err)
	}
	defer cons.Close()

	receiveAll := func(phase string) (*pulsar.Message, error) {
		var first *pulsar.Message
		for i := 0; i < n; i++ {
			m, err := receiveOne(ctx, cons)
			if err != nil {
				return nil, fmt.Errorf("%s receive %d: %w", phase, i, err)
			}
			if want := fmt.Sprintf("s%d", i); string(m.Payload()) != want {
				return nil, fmt.Errorf("%s record %d = %q, want %q", phase, i, m.Payload(), want)
			}
			cons.Ack(m)
			if i == 0 {
				first = &m
			}
		}
		return first, nil
	}
	first, err := receiveAll("first")
	if err != nil {
		return "", err
	}
	if first == nil {
		return "", errors.New("no first record received")
	}

	if err := cons.Seek((*first).ID()); err != nil {
		return "", fmt.Errorf("seek: %w", err)
	}
	if _, err := receiveAll("replay"); err != nil {
		return "", err
	}
	return fmt.Sprintf(`{"replayed":%d,"after_seek":true}`, n), nil
}

// compressionIsRefused pins the documented boundary: the adapter has no
// decompressor, so it must answer a compressed send with an error instead of
// storing opaque bytes. A third-party client that enables compression has to
// see that error.
func compressionIsRefused(addr string) (string, error) {
	// The Go client answers the broker's SEND_ERROR with a retry loop instead
	// of surfacing it, so the honest assertion is "the compressed send never
	// succeeds" within a bounded window, not "Send returns an error".
	ctx, cancel := ctxFor(6 * time.Second)
	defer cancel()
	c, err := client(addr)
	if err != nil {
		return "", err
	}
	defer c.Close()

	topic := unique("conformance-compression")
	p, err := c.CreateProducer(pulsar.ProducerOptions{
		Topic:           topic,
		CompressionType: pulsar.ZSTD,
	})
	if err != nil {
		return "", fmt.Errorf("create producer: %w", err)
	}
	defer p.Close()
	_, err = p.Send(ctx, &pulsar.ProducerMessage{Payload: []byte("compressed")})
	if err == nil {
		return "", errors.New("compressed send succeeded; the adapter should refuse it")
	}
	return fmt.Sprintf(`{"refused_within_seconds":6,"last_error":%q}`, shortError(err)), nil
}

func shortError(err error) string {
	s := err.Error()
	if len(s) > 120 {
		return s[:120]
	}
	return s
}

func isTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		strings.Contains(strings.ToLower(err.Error()), "timeout")
}

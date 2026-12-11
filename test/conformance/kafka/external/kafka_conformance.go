// External conformance driver: drive a real UnifiedMQ Kafka listener with the
// official Go client IBM/sarama.
//
// This is the second, independent client family for `docs/protocol-compatibility.md'
// §4.8: S5 cross-checked the Java `kafka-clients' library; this program
// exercises the same published contract through sarama. It never speaks the
// wire protocol by hand -- every case goes through Client / SyncProducer /
// Consumer / ConsumerGroup.
//
// Usage (the CT suite supplies the address and picks one case):
//
//	go run . --broker 127.0.0.1:PORT --case produce_consume
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type env struct {
	addr     string
	saslUser string
	saslPass string
}

type caseFn func(env) (string, error)

var registry = []struct {
	name string
	fn   caseFn
}{
	{"metadata_and_partitions", metadataAndPartitions},
	{"produce_consume", produceConsume},
	{"key_roundtrip", keyRoundtrip},
	{"headers_roundtrip", headersRoundtrip},
	{"offsets_are_sequential", offsetsAreSequential},
	{"consume_from_newest", consumeFromNewest},
	{"consumer_group_delivers", consumerGroupDelivers},
	{"consumer_group_commits_and_resumes", consumerGroupCommitsAndResumes},
	{"consumer_group_two_members", consumerGroupTwoMembers},
	{"leave_group_frees_membership", leaveGroupFreesMembership},
	{"sasl_plain_auth", saslPlainAuth},
	{"compression_gzip_accepted_snappy_refused", compressionGzipAcceptedSnappyRefused},
	{"idempotent_producer", idempotentProducer},
}

func main() {
	broker := flag.String("broker", "", "host:port")
	only := flag.String("case", "", "run a single case")
	saslUser := flag.String("sasl-user", "", "SASL/PLAIN user for the auth cases")
	saslPass := flag.String("sasl-password", "", "SASL/PLAIN password")
	flag.Parse()

	if *broker == "" {
		fmt.Fprintln(os.Stderr, "--broker is required")
		os.Exit(2)
	}
	e := env{addr: *broker, saslUser: *saslUser, saslPass: *saslPass}

	ran, failed := 0, 0
	for _, c := range registry {
		if *only != "" && *only != c.name {
			continue
		}
		ran++
		start := time.Now()
		detail, err := c.fn(e)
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

// baseConfig pins the protocol version sarama negotiates. V2.3.0.0 emits the
// non-flexible request versions this adapter dispatches (Metadata v7, Produce
// v7, Fetch v11, LeaveGroup v2); a newer setting would ask for flexible
// versions the adapter does not implement.
func baseConfig() *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_3_0_0
	cfg.ClientID = "unifiedmq-sarama-conformance"
	cfg.Metadata.Retry.Max = 2
	cfg.Metadata.Retry.Backoff = 200 * time.Millisecond
	cfg.Net.DialTimeout = 5 * time.Second
	// JoinGroup is allowed to park until the group's rebalance timeout; the
	// read deadline has to outlive that, exactly as with a real broker.
	cfg.Net.ReadTimeout = 40 * time.Second
	cfg.Net.WriteTimeout = 30 * time.Second
	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Consumer.Return.Errors = true
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	cfg.Consumer.Group.Session.Timeout = 10 * time.Second
	cfg.Consumer.Group.Heartbeat.Interval = 3 * time.Second
	cfg.Consumer.Group.Rebalance.Timeout = 6 * time.Second
	cfg.Consumer.Group.Rebalance.Retry.Max = 3
	return cfg
}

func newClient(e env, cfg *sarama.Config) (sarama.Client, error) {
	client, err := sarama.NewClient(strings.Split(e.addr, ","), cfg)
	if err != nil {
		return nil, fmt.Errorf("new client: %w", err)
	}
	return client, nil
}

// manualClient returns a client whose producer partitions on the message's own
// `Partition' field, so every case can address partition 0 or 1 explicitly and
// assert offsets without a hash function in the way.
func manualClient(e env) (sarama.Client, error) {
	cfg := baseConfig()
	cfg.Producer.Partitioner = sarama.NewManualPartitioner
	return newClient(e, cfg)
}

// send is a thin wrapper that keeps the cases readable: manual partitioning is
// selected per message so offsets are deterministic.
func send(p sarama.SyncProducer, topic string, partition int32,
	key, value string, headers []sarama.RecordHeader) (int32, int64, error) {
	msg := &sarama.ProducerMessage{
		Topic:     topic,
		Partition: partition,
		Value:     sarama.StringEncoder(value),
		Headers:   headers,
	}
	if key != "" {
		msg.Key = sarama.StringEncoder(key)
	}
	return p.SendMessage(msg)
}

func consumeN(client sarama.Client, topic string, partition int32,
	from int64, n int) ([]*sarama.ConsumerMessage, error) {
	consumer, err := sarama.NewConsumerFromClient(client)
	if err != nil {
		return nil, fmt.Errorf("new consumer: %w", err)
	}
	defer consumer.Close()
	pc, err := consumer.ConsumePartition(topic, partition, from)
	if err != nil {
		return nil, fmt.Errorf("consume partition: %w", err)
	}
	defer pc.Close()
	out := make([]*sarama.ConsumerMessage, 0, n)
	deadline := time.After(20 * time.Second)
	for len(out) < n {
		select {
		case msg := <-pc.Messages():
			out = append(out, msg)
		case err := <-pc.Errors():
			return nil, fmt.Errorf("consume error: %w", err)
		case <-deadline:
			return nil, fmt.Errorf("timed out after %d/%d messages", len(out), n)
		}
	}
	return out, nil
}

func unique(suffix string) string {
	return fmt.Sprintf("%s-%d", suffix, time.Now().UnixNano())
}

//%%%_* cases -----------------------------------------------------------------

func metadataAndPartitions(e env) (string, error) {
	client, err := newClient(e, baseConfig())
	if err != nil {
		return "", err
	}
	defer client.Close()

	brokers := client.Brokers()
	if len(brokers) != 1 {
		return "", fmt.Errorf("expected 1 broker, got %d", len(brokers))
	}
	topic := unique("meta-topic")
	parts, err := client.Partitions(topic)
	if err != nil {
		return "", fmt.Errorf("partitions: %w", err)
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
	if len(parts) != 2 || parts[0] != 0 || parts[1] != 1 {
		return "", fmt.Errorf("expected partitions [0 1], got %v", parts)
	}
	for _, p := range parts {
		off, err := client.GetOffset(topic, p, sarama.OffsetNewest)
		if err != nil {
			return "", fmt.Errorf("newest offset p%d: %w", p, err)
		}
		if off != 0 {
			return "", fmt.Errorf("new topic p%d should start empty, newest=%d", p, off)
		}
	}
	leader, err := client.Leader(topic, 0)
	if err != nil {
		return "", fmt.Errorf("leader: %w", err)
	}
	addr := leader.Addr()
	return fmt.Sprintf("brokers=1 partitions=%v leader=%s host=%s",
		parts, addr, strings.Split(addr, ":")[0]), nil
}

func produceConsume(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	topic := unique("produce-consume")
	part, off, err := send(producer, topic, 0, "", "hello-kafka", nil)
	if err != nil {
		return "", fmt.Errorf("send: %w", err)
	}
	if part != 0 || off != 0 {
		return "", fmt.Errorf("expected partition 0 offset 0, got %d/%d", part, off)
	}
	msgs, err := consumeN(client, topic, 0, sarama.OffsetOldest, 1)
	if err != nil {
		return "", err
	}
	if string(msgs[0].Value) != "hello-kafka" {
		return "", fmt.Errorf("value mismatch: %q", msgs[0].Value)
	}
	return fmt.Sprintf("offset=%d value=%q", msgs[0].Offset, msgs[0].Value), nil
}

func keyRoundtrip(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	topic := unique("key-topic")
	if _, _, err := send(producer, topic, 0, "the-key", "the-value", nil); err != nil {
		return "", fmt.Errorf("send: %w", err)
	}
	msgs, err := consumeN(client, topic, 0, sarama.OffsetOldest, 1)
	if err != nil {
		return "", err
	}
	if string(msgs[0].Key) != "the-key" {
		return "", fmt.Errorf("key mismatch: %q", msgs[0].Key)
	}
	if string(msgs[0].Value) != "the-value" {
		return "", fmt.Errorf("value mismatch: %q", msgs[0].Value)
	}
	return fmt.Sprintf("key=%q value=%q", msgs[0].Key, msgs[0].Value), nil
}

func headersRoundtrip(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	topic := unique("headers-topic")
	headers := []sarama.RecordHeader{
		{Key: []byte("ce-type"), Value: []byte("com.example.created")},
		{Key: []byte("ce-source"), Value: []byte("conformance")},
	}
	if _, _, err := send(producer, topic, 0, "", "with-headers", headers); err != nil {
		return "", fmt.Errorf("send: %w", err)
	}
	msgs, err := consumeN(client, topic, 0, sarama.OffsetOldest, 1)
	if err != nil {
		return "", err
	}
	got := map[string]string{}
	for _, h := range msgs[0].Headers {
		got[string(h.Key)] = string(h.Value)
	}
	for _, want := range headers {
		if got[string(want.Key)] != string(want.Value) {
			return "", fmt.Errorf("header %q = %q, want %q",
				want.Key, got[string(want.Key)], want.Value)
		}
	}
	return fmt.Sprintf("%d headers round-tripped", len(got)), nil
}

func offsetsAreSequential(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	topic := unique("offsets-topic")
	const n = 10
	for i := 0; i < n; i++ {
		part, off, err := send(producer, topic, 0, "", fmt.Sprintf("m-%02d", i), nil)
		if err != nil {
			return "", fmt.Errorf("send %d: %w", i, err)
		}
		if part != 0 || off != int64(i) {
			return "", fmt.Errorf("send %d returned %d/%d", i, part, off)
		}
	}
	newest, err := client.GetOffset(topic, 0, sarama.OffsetNewest)
	if err != nil {
		return "", fmt.Errorf("newest: %w", err)
	}
	oldest, err := client.GetOffset(topic, 0, sarama.OffsetOldest)
	if err != nil {
		return "", fmt.Errorf("oldest: %w", err)
	}
	if newest != n || oldest != 0 {
		return "", fmt.Errorf("expected offsets 0..%d, got oldest=%d newest=%d",
			n, oldest, newest)
	}
	msgs, err := consumeN(client, topic, 0, sarama.OffsetOldest, n)
	if err != nil {
		return "", err
	}
	for i, m := range msgs {
		if m.Offset != int64(i) || string(m.Value) != fmt.Sprintf("m-%02d", i) {
			return "", fmt.Errorf("message %d is offset=%d value=%q",
				i, m.Offset, m.Value)
		}
	}
	return fmt.Sprintf("offsets 0..%d sequential, newest=%d", n-1, newest), nil
}

func consumeFromNewest(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	topic := unique("newest-topic")
	for i := 0; i < 3; i++ {
		if _, _, err := send(producer, topic, 0, "", fmt.Sprintf("old-%d", i), nil); err != nil {
			return "", fmt.Errorf("send old %d: %w", i, err)
		}
	}
	consumer, err := sarama.NewConsumerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("new consumer: %w", err)
	}
	defer consumer.Close()
	pc, err := consumer.ConsumePartition(topic, 0, sarama.OffsetNewest)
	if err != nil {
		return "", fmt.Errorf("consume: %w", err)
	}
	defer pc.Close()
	// A tailing consumer has no committed position for a fresh topic: give the
	// broker time to register it, then publish one record.
	time.Sleep(300 * time.Millisecond)
	if _, _, err := send(producer, topic, 0, "", "new-0", nil); err != nil {
		return "", fmt.Errorf("send new: %w", err)
	}
	select {
	case msg := <-pc.Messages():
		if string(msg.Value) != "new-0" || msg.Offset != 3 {
			return "", fmt.Errorf("tail consumer saw %q at offset %d",
				msg.Value, msg.Offset)
		}
		return fmt.Sprintf("tail consumer saw only offset %d", msg.Offset), nil
	case err := <-pc.Errors():
		return "", fmt.Errorf("consume error: %w", err)
	case <-time.After(20 * time.Second):
		return "", errors.New("tail consumer timed out")
	}
}

type collector struct {
	mu    sync.Mutex
	msgs  []*sarama.ConsumerMessage
	ready chan struct{}
	once  sync.Once
}

func (c *collector) Setup(sess sarama.ConsumerGroupSession) error {
	if os.Getenv("KAFKA_CONFORMANCE_DEBUG") != "" {
		fmt.Printf("DEBUG setup member=%s generation=%d claims=%v\n",
			sess.MemberID(), sess.GenerationID(), sess.Claims())
	}
	c.once.Do(func() { close(c.ready) })
	return nil
}
func (c *collector) Cleanup(sarama.ConsumerGroupSession) error { return nil }
func (c *collector) ConsumeClaim(sess sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		c.mu.Lock()
		c.msgs = append(c.msgs, msg)
		c.mu.Unlock()
		sess.MarkMessage(msg, "")
	}
	return nil
}

func newCollector() *collector {
	return &collector{ready: make(chan struct{})}
}

func (c *collector) snapshot() []*sarama.ConsumerMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*sarama.ConsumerMessage, len(c.msgs))
	copy(out, c.msgs)
	return out
}

func (c *collector) waitReady(d time.Duration) bool {
	select {
	case <-c.ready:
		return true
	case <-time.After(d):
		return false
	}
}

func (c *collector) wait(n int, d time.Duration) []*sarama.ConsumerMessage {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if got := c.snapshot(); len(got) >= n {
			return got
		}
		time.Sleep(100 * time.Millisecond)
	}
	return c.snapshot()
}

// groupSession runs one ConsumerGroup until the case is done: sarama requires
// the caller to loop on Consume so the group can rebalance.
type groupSession struct {
	group  sarama.ConsumerGroup
	cancel context.CancelFunc
	done   chan struct{}
}

func startGroup(client sarama.Client, groupID string, topic string,
	c *collector) (*groupSession, error) {
	group, err := sarama.NewConsumerGroupFromClient(groupID, client)
	if err != nil {
		return nil, fmt.Errorf("consumer group: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	gs := &groupSession{group: group, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(gs.done)
		for ctx.Err() == nil {
			err := group.Consume(ctx, []string{topic}, c)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				// A rebalance makes Consume return; keep the session alive by
				// looping, but say so in the log instead of dying silently.
				fmt.Printf("group %s consume loop: %v\n", groupID, err)
				time.Sleep(200 * time.Millisecond)
			}
		}
	}()
	return gs, nil
}

func (g *groupSession) close() error {
	g.cancel()
	<-g.done
	return g.group.Close()
}

func seedPartition(producer sarama.SyncProducer, topic string, partition int32,
	prefix string, n int) error {
	for i := 0; i < n; i++ {
		if _, _, err := send(producer, topic, partition, "",
			fmt.Sprintf("%s-%d", prefix, i), nil); err != nil {
			return fmt.Errorf("seed %s %d: %w", prefix, i, err)
		}
	}
	return nil
}

func consumerGroupDelivers(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	topic := unique("group-topic")
	if err := seedPartition(producer, topic, 0, "p0", 3); err != nil {
		return "", err
	}
	if err := seedPartition(producer, topic, 1, "p1", 3); err != nil {
		return "", err
	}
	c := newCollector()
	gs, err := startGroup(client, unique("group"), topic, c)
	if err != nil {
		return "", err
	}
	msgs := c.wait(6, 30*time.Second)
	closeErr := gs.close()
	if len(msgs) != 6 {
		return "", fmt.Errorf("expected 6 messages, got %d", len(msgs))
	}
	seen := map[string]bool{}
	for _, m := range msgs {
		seen[string(m.Value)] = true
	}
	if len(seen) != 6 {
		return "", fmt.Errorf("expected 6 distinct values, got %d", len(seen))
	}
	if closeErr != nil {
		return "", fmt.Errorf("group close: %w", closeErr)
	}
	return fmt.Sprintf("6 distinct messages across 2 partitions, close ok"), nil
}

func consumerGroupCommitsAndResumes(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	topic := unique("commit-topic")
	group := unique("commit-group")
	if err := seedPartition(producer, topic, 0, "seed", 4); err != nil {
		return "", err
	}
	first := newCollector()
	gs, err := startGroup(client, group, topic, first)
	if err != nil {
		return "", err
	}
	if got := first.wait(4, 30*time.Second); len(got) != 4 {
		_ = gs.close()
		return "", fmt.Errorf("first session got %d/4 messages", len(got))
	}
	// sarama commits marked offsets on rebalance/close; wait for the commit to
	// land before the second session asks for it.
	time.Sleep(500 * time.Millisecond)
	if err := gs.close(); err != nil {
		return "", fmt.Errorf("close first session: %w", err)
	}

	second := newCollector()
	gs2, err := startGroup(client, group, topic, second)
	if err != nil {
		return "", err
	}
	time.Sleep(5 * time.Second)
	replayed := second.snapshot()
	if err := gs2.close(); err != nil {
		return "", fmt.Errorf("close second session: %w", err)
	}
	if len(replayed) != 0 {
		return "", fmt.Errorf("committed offsets were not honoured: %d replayed",
			len(replayed))
	}
	return "second session resumed after the committed offset (0 replays)", nil
}

func consumerGroupTwoMembers(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	// One client per member. sarama holds a per-connection lock across each
	// request/response, so two group members sharing one client cannot
	// heartbeat while the other member's JoinGroup is parked; that is a client
	// limitation, not something the broker can fix. Two consumer processes (the
	// normal deployment) each have their own connection.
	client2, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client2.Close()

	topic := unique("two-member-topic")
	group := unique("two-member-group")
	c1 := newCollector()
	g1, err := startGroup(client, group, topic, c1)
	if err != nil {
		return "", err
	}
	defer func() { _ = g1.close() }()
	if !c1.waitReady(20 * time.Second) {
		return "", errors.New("first member never joined the group")
	}
	c2 := newCollector()
	g2, err := startGroup(client2, group, topic, c2)
	if err != nil {
		return "", err
	}
	defer func() { _ = g2.close() }()
	if !c2.waitReady(25 * time.Second) {
		return "", errors.New("second member never joined the group")
	}
	// Seed only after both members own their partitions, so the split comes
	// from the assignment rather than from who happened to be first.
	if err := seedPartition(producer, topic, 0, "a", 3); err != nil {
		return "", err
	}
	if err := seedPartition(producer, topic, 1, "b", 3); err != nil {
		return "", err
	}

	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		if len(c1.snapshot())+len(c2.snapshot()) >= 6 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	all := append(c1.snapshot(), c2.snapshot()...)
	seen := map[string]bool{}
	for _, m := range all {
		seen[string(m.Value)] = true
	}
	if len(all) != 6 || len(seen) != 6 {
		return "", fmt.Errorf("expected 6 distinct messages, got %d (%d distinct)",
			len(all), len(seen))
	}
	if len(c1.snapshot()) == 0 || len(c2.snapshot()) == 0 {
		return "", fmt.Errorf("one member received nothing (member1=%d member2=%d)",
			len(c1.snapshot()), len(c2.snapshot()))
	}
	return fmt.Sprintf("six messages split across two members (m1=%d m2=%d)",
		len(c1.snapshot()), len(c2.snapshot())), nil
}

func leaveGroupFreesMembership(e env) (string, error) {
	client, err := manualClient(e)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	defer producer.Close()

	topic := unique("leave-topic")
	group := unique("leave-group")
	if err := seedPartition(producer, topic, 0, "x", 2); err != nil {
		return "", err
	}
	if err := seedPartition(producer, topic, 1, "y", 2); err != nil {
		return "", err
	}
	first := newCollector()
	g1, err := startGroup(client, group, topic, first)
	if err != nil {
		return "", err
	}
	if got := first.wait(4, 30*time.Second); len(got) != 4 {
		_ = g1.close()
		return "", fmt.Errorf("first member got %d/4", len(got))
	}
	time.Sleep(500 * time.Millisecond)
	if err := g1.close(); err != nil {
		return "", fmt.Errorf("close first member: %w", err)
	}

	// Seed after the leave so the replacement member must own both partitions
	// to see them; a stuck ghost member would leave one partition unclaimed.
	if err := seedPartition(producer, topic, 0, "x2", 1); err != nil {
		return "", err
	}
	if err := seedPartition(producer, topic, 1, "y2", 1); err != nil {
		return "", err
	}
	second := newCollector()
	g2, err := startGroup(client, group, topic, second)
	if err != nil {
		return "", err
	}
	defer func() { _ = g2.close() }()
	got := second.wait(2, 30*time.Second)
	if len(got) != 2 {
		return "", fmt.Errorf("replacement member got %d/2 after the leave", len(got))
	}
	return fmt.Sprintf("leave freed both partitions (%d messages seen)", len(got)), nil
}

func saslPlainAuth(e env) (string, error) {
	if e.saslUser == "" {
		return "", errors.New("--sasl-user is required for sasl_plain_auth")
	}
	good := baseConfig()
	good.Net.SASL.Enable = true
	good.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	good.Net.SASL.Version = sarama.SASLHandshakeV1
	good.Net.SASL.User = e.saslUser
	good.Net.SASL.Password = e.saslPass
	client, err := newClient(e, good)
	if err != nil {
		return "", fmt.Errorf("authenticated client: %w", err)
	}
	client.Close()

	bad := baseConfig()
	bad.Metadata.Retry.Max = 0
	bad.Net.SASL.Enable = true
	bad.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	bad.Net.SASL.Version = sarama.SASLHandshakeV1
	bad.Net.SASL.User = e.saslUser
	bad.Net.SASL.Password = e.saslPass + "-wrong"
	if client, err := newClient(e, bad); err == nil {
		client.Close()
		return "", errors.New("wrong password was accepted")
	}
	return "PLAIN accepted for the right password, refused for the wrong one", nil
}

// idempotentProducer drives sarama's idempotent producer (Producer.Idempotent),
// which only works if the broker honours the producer id it hands out in
// InitProducerId and validates the base_sequence stamped on every batch. The
// adapter keeps that sequence per {producer id, topic, partition} and answers a
// retried range with the offset it already has instead of appending a copy
// (kafka_conn_SUITE:idempotent_produce_deduplicates_a_retry pins the retry
// path; this case proves a real client runs with idempotence enabled and that
// its offsets stay dense).
func idempotentProducer(e env) (string, error) {
	cfg := baseConfig()
	cfg.Producer.Idempotent = true
	cfg.Producer.Partitioner = sarama.NewManualPartitioner
	// An idempotent producer keeps one in-flight request per connection.
	cfg.Net.MaxOpenRequests = 1
	client, err := newClient(e, cfg)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}

	topic := unique("idempotent-topic")
	for i := 0; i < 5; i++ {
		_, offset, err := send(producer, topic, 0, "", fmt.Sprintf("idem-%d", i), nil)
		if err != nil {
			producer.Close()
			return "", fmt.Errorf("send %d: %w", i, err)
		}
		if offset != int64(i) {
			producer.Close()
			return "", fmt.Errorf("message %d got offset %d", i, offset)
		}
	}
	producer.Close()

	messages, err := consumeN(client, topic, 0, sarama.OffsetOldest, 5)
	if err != nil {
		return "", err
	}
	for i, msg := range messages {
		if got := string(msg.Value); got != fmt.Sprintf("idem-%d", i) {
			return "", fmt.Errorf("message %d = %q", i, got)
		}
		if msg.Offset != int64(i) {
			return "", fmt.Errorf("message %d offset = %d", i, msg.Offset)
		}
	}
	return "idempotent producer: 5 messages at offsets 0..4, no duplicates", nil
}

// compressionGzipAcceptedSnappyRefused pins the 2026-12-11 compression policy:
// gzip batches are decoded/stored/served back byte-for-byte, while a codec the
// adapter does not implement (snappy) is refused with a visible error instead
// of being accepted and stored unreadable. Before this case, any compressed
// produce was refused (CORRUPT_MESSAGE), which made gzip producers unusable.
func compressionGzipAcceptedSnappyRefused(e env) (string, error) {
	cfg := baseConfig()
	cfg.Producer.Partitioner = sarama.NewManualPartitioner
	cfg.Producer.Compression = sarama.CompressionGZIP
	client, err := newClient(e, cfg)
	if err != nil {
		return "", err
	}
	defer client.Close()
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return "", fmt.Errorf("producer: %w", err)
	}
	topic := unique("gzip-topic")
	_, offset, err := send(producer, topic, 0, "gzip-key", "gzip-payload", nil)
	if err != nil {
		return "", fmt.Errorf("gzip produce: %w", err)
	}
	messages, err := consumeN(client, topic, 0, offset, 1)
	if err != nil {
		return "", fmt.Errorf("gzip consume: %w", err)
	}
	if got := string(messages[0].Value); got != "gzip-payload" {
		return "", fmt.Errorf("gzip roundtrip value = %q", got)
	}
	producer.Close()

	snappyCfg := baseConfig()
	snappyCfg.Producer.Partitioner = sarama.NewManualPartitioner
	snappyCfg.Producer.Compression = sarama.CompressionSnappy
	snappyClient, err := newClient(e, snappyCfg)
	if err != nil {
		return "", err
	}
	defer snappyClient.Close()
	snappyProducer, err := sarama.NewSyncProducerFromClient(snappyClient)
	if err != nil {
		return "", fmt.Errorf("snappy producer: %w", err)
	}
	defer snappyProducer.Close()

	snappyTopic := unique("snappy-topic")
	done := make(chan error, 1)
	go func() {
		_, _, err := send(snappyProducer, snappyTopic, 0, "", "snappy", nil)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			return "", errors.New("snappy produce was accepted")
		}
		return fmt.Sprintf("gzip accepted (offset %d), snappy refused: %v", offset, err), nil
	case <-time.After(15 * time.Second):
		return "", errors.New("snappy produce neither succeeded nor failed in 15s")
	}
}

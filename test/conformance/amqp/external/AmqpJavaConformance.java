/// L3 external conformance: drive the real AMQP listener with the official
/// RabbitMQ Java client (`com.rabbitmq:amqp-client`).
///
/// Why this exists. `docs/protocol-conformance-validation.md' §5 calls for a
/// second, independent client family to cross-check the Go `amqp091-go'
/// evidence in `test/protocol-compatibility/amqp/'. The RabbitMQ Java client is
/// the reference AMQP 0-9-1 client from the RabbitMQ project itself, and it is
/// available offline in `~/.m2'. One publish/consume path per case, asserted
/// against the contracts published in `docs/protocol-compatibility.md' §4.7.
///
/// What this is NOT:
///   * It is NOT an OASIS AMQP conformance suite, and it is not a
///     standards-certification claim.
///   * It does NOT replace `amqp_conn_SUITE' (frame-level and negative
///     semantics) or `test/protocol-compatibility/amqp/' (the Go client
///     crossing). It is a second third-party client's outside-in view.
///
/// Execution model: `java -cp <amqp-client>:<slf4j-api> AmqpJavaConformance.java
/// --host H --port P --case NAME' (JDK single-file source mode). Exit 0 on
/// success, 1 on any assertion failure, 2 on a usage error.

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AuthenticationFailureException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.ShutdownSignalException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

public final class AmqpJavaConformance {

    private static final String USER = "guest";
    private static final String PASS = "guest";
    private static final long QUIET_MS = 700L;
    private static final long POLL_TIMEOUT_MS = 5000L;

    /// Named queues are suffixed so a manually re-run case against the same
    /// broker cannot inherit messages from the previous attempt.
    private static final String NONCE = Long.toHexString(System.nanoTime());

    private static String host = "127.0.0.1";
    private static int port = 5672;

    public static void main(String[] args) {
        String caseName = null;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--host":
                    host = args[++i];
                    break;
                case "--port":
                    port = Integer.parseInt(args[++i]);
                    break;
                case "--case":
                    caseName = args[++i];
                    break;
                default:
                    usage("unknown argument: " + args[i]);
                    return;
            }
        }
        if (caseName == null) {
            usage("--case is required");
            return;
        }
        try {
            String detail = run(caseName);
            System.out.println("PASS " + caseName + ": " + detail);
        } catch (Throwable t) {
            System.out.println("FAIL " + caseName + ": " + t);
            t.printStackTrace(System.out);
            System.exit(1);
        }
    }

    private static void usage(String why) {
        System.err.println(why);
        System.err.println("usage: AmqpJavaConformance.java --host H --port P "
                                   + "--case NAME");
        System.exit(2);
    }

    private static String run(String name) throws Exception {
        switch (name) {
            case "connect_and_channel":
                return connectAndChannel();
            case "direct_pubsub":
                return directPubsub();
            case "fanout_to_three_queues":
                return fanoutToThreeQueues();
            case "topic_routing":
                return topicRouting();
            case "queue_lifecycle":
                return queueLifecycle();
            case "consume_ack_no_redelivery":
                return consumeAckNoRedelivery();
            case "nack_requeue_redelivers":
                return nackRequeueRedelivers();
            case "publisher_confirm":
                return publisherConfirm();
            case "bad_credentials_refused":
                return badCredentialsRefused();
            case "properties_roundtrip":
                return propertiesRoundtrip();
            default:
                throw new IllegalArgumentException("unknown case: " + name);
        }
    }

    // ---------------------------------------------------------------------
    // Cases
    // ---------------------------------------------------------------------

    /// Connection.Start carries the server's product/version, the client can
    /// open several channels, and closing one channel leaves the other usable.
    private static String connectAndChannel() throws Exception {
        try (Connection conn = open("connect")) {
            check(conn.isOpen(), "connection is not open after the handshake");
            Map<String, Object> server = conn.getServerProperties();
            eq("UnifiedMQ", String.valueOf(server.get("product")),
               "server product");
            eq("0.1.0", String.valueOf(server.get("version")),
               "server version");
            eq("Erlang", String.valueOf(server.get("platform")),
               "server platform");

            Channel first = conn.createChannel();
            Channel second = conn.createChannel();
            eqInt(1, first.getChannelNumber(), "first channel number");
            eqInt(2, second.getChannelNumber(), "second channel number");
            check(first.isOpen() && second.isOpen(), "channels are not open");

            first.close();
            check(!first.isOpen(), "closed channel still reports open");
            check(second.isOpen(),
                  "closing one channel also closed the sibling channel");
            String q = second.queueDeclare().getQueue();
            second.basicPublish("", q, null, bytes("still-alive"));
            eq("still-alive", body(getOne(second, q)),
               "sibling channel after the first one closed");
            second.close();
            return "connection open, server product UnifiedMQ, channels 1 and 2 "
                   + "independent";
        }
    }

    /// A direct exchange delivers the messages whose routing key matches the
    /// binding and nothing else, in publish order, with the exchange and
    /// routing key visible in the envelope.
    private static String directPubsub() throws Exception {
        try (Connection conn = open("direct");
             Channel ch = conn.createChannel()) {
            String exchange = "ex.direct.java";
            String queue = "q.direct.java." + NONCE;
            ch.exchangeDeclare(exchange, "direct", false, false, null);
            ch.queueDeclare(queue, false, true, true, null);
            ch.queueBind(queue, exchange, "alpha");

            ch.basicPublish(exchange, "alpha", null, bytes("first"));
            ch.basicPublish(exchange, "beta", null, bytes("must-not-arrive"));
            ch.basicPublish(exchange, "alpha", null, bytes("second"));

            GetResponse first = getOne(ch, queue);
            GetResponse second = getOne(ch, queue);
            eq("first", body(first), "first matching body");
            eq("second", body(second), "second matching body");
            eq(exchange, first.getEnvelope().getExchange(), "delivered exchange");
            eq("alpha", first.getEnvelope().getRoutingKey(),
               "delivered routing key");
            expectNone(ch, queue);
            return "direct delivered 2 matching messages in order and dropped "
                   + "the non-matching key";
        }
    }

    /// One publish to a fanout exchange reaches all three bound queues exactly
    /// once each.
    private static String fanoutToThreeQueues() throws Exception {
        try (Connection conn = open("fanout");
             Channel ch = conn.createChannel()) {
            String exchange = "ex.fanout.java";
            ch.exchangeDeclare(exchange, "fanout", false, false, null);
            List<String> queues = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                String q = ch.queueDeclare().getQueue();
                ch.queueBind(q, exchange, "");
                queues.add(q);
            }
            ch.basicPublish(exchange, "ignored", null, bytes("all-three"));
            for (String q : queues) {
                eq("all-three", body(getOne(ch, q)),
                   "fanout body on queue " + q);
            }
            for (String q : queues) {
                expectNone(ch, q);
            }
            return "one fanout publish reached 3 bound queues exactly once";
        }
    }

    /// `stock.*' matches exactly one word and `stock.#' matches the rest; a
    /// message with a different first word reaches neither.
    private static String topicRouting() throws Exception {
        try (Connection conn = open("topic");
             Channel ch = conn.createChannel()) {
            String exchange = "ex.topic.java";
            ch.exchangeDeclare(exchange, "topic", false, false, null);
            String oneWord = ch.queueDeclare().getQueue();
            String manyWords = ch.queueDeclare().getQueue();
            ch.queueBind(oneWord, exchange, "stock.*");
            ch.queueBind(manyWords, exchange, "stock.#");

            ch.basicPublish(exchange, "stock.usd", null, bytes("one-word"));
            eq("one-word", body(getOne(ch, oneWord)),
               "stock.* must match stock.usd");
            eq("one-word", body(getOne(ch, manyWords)),
               "stock.# must match stock.usd");

            ch.basicPublish(exchange, "stock.usd.nyse", null,
                            bytes("two-words"));
            eq("two-words", body(getOne(ch, manyWords)),
               "stock.# must match stock.usd.nyse");
            ch.basicPublish(exchange, "bond.usd", null, bytes("other-family"));

            expectNone(ch, oneWord);
            expectNone(ch, manyWords);
            return "topic: * matched one word, # matched the remainder, a "
                   + "different first word matched neither";
        }
    }

    /// Declare/passive/purge/delete and the 404 NOT_FOUND that a passive
    /// declare of a deleted queue must produce.
    private static String queueLifecycle() throws Exception {
        try (Connection conn = open("lifecycle");
             Channel ch = conn.createChannel()) {
            String queue = "q.lifecycle.java." + NONCE;
            AMQP.Queue.DeclareOk declared =
                ch.queueDeclare(queue, false, false, false, null);
            eq(queue, declared.getQueue(), "declared queue name");
            eqInt(0, declared.getMessageCount(), "message count at declare");
            ch.queueDeclarePassive(queue);

            ch.basicPublish("", queue, null, bytes("m1"));
            ch.basicPublish("", queue, null, bytes("m2"));
            eqInt(2, waitMessageCount(ch, queue, 2),
                  "message count via passive declare");

            eqInt(2, ch.queuePurge(queue).getMessageCount(), "purged count");
            eqInt(0, ch.queueDeclarePassive(queue).getMessageCount(),
                  "message count after purge");
            eqInt(0, ch.queueDelete(queue).getMessageCount(),
                  "deleted queue message count");

            Channel dead = conn.createChannel();
            try {
                dead.queueDeclarePassive(queue);
                throw new AssertionError(
                    "passive declare of a deleted queue succeeded");
            } catch (IOException | ShutdownSignalException e) {
                ShutdownSignalException shutdown = shutdownCause(e);
                check(shutdown != null,
                      "expected a channel-level shutdown, got " + e);
                eqInt(404, channelCloseCode(shutdown),
                      "reply code for passive declare of a missing queue");
                check(!shutdown.isHardError(),
                      "a missing queue must close the channel, not the "
                      + "connection");
            }

            Channel fresh = conn.createChannel();
            fresh.queueDeclare(queue, false, false, false, null);
            fresh.queueDeclarePassive(queue);
            fresh.queueDelete(queue);
            return "declare/passive/purge(2)/delete(0), passive on the deleted "
                   + "queue closed the channel with 404, and a re-declare "
                   + "succeeded (the WAL keeps deleted messages, RQ-12)";
        }
    }

    /// A manual ack removes the messages: a later consumer on the same queue
    /// sees nothing, and a multiple ack covers all the earlier delivery tags.
    private static String consumeAckNoRedelivery() throws Exception {
        try (Connection conn = open("ack");
             Channel ch = conn.createChannel()) {
            String queue = ch.queueDeclare("q.ack.java." + NONCE, false, true,
                                           false, null).getQueue();
            for (String b : new String[] {"a", "b", "c"}) {
                ch.basicPublish("", queue, null, bytes(b));
            }

            BlockingQueue<Delivery> inbox = new ArrayBlockingQueue<>(16);
            String tag = ch.basicConsume(queue, false, newCollector(ch, inbox));
            Delivery d1 = take(inbox, "first delivery");
            Delivery d2 = take(inbox, "second delivery");
            Delivery d3 = take(inbox, "third delivery");
            eq("a", new String(d1.getBody(), StandardCharsets.UTF_8),
               "first body");
            eq("b", new String(d2.getBody(), StandardCharsets.UTF_8),
               "second body");
            eq("c", new String(d3.getBody(), StandardCharsets.UTF_8),
               "third body");
            long t1 = d1.getEnvelope().getDeliveryTag();
            long t2 = d2.getEnvelope().getDeliveryTag();
            long t3 = d3.getEnvelope().getDeliveryTag();
            check(t1 < t2 && t2 < t3,
                  "delivery tags are not strictly increasing: " + t1 + ","
                  + t2 + "," + t3);
            ch.basicAck(t3, true);
            ch.basicCancel(tag);

            BlockingQueue<Delivery> after = new ArrayBlockingQueue<>(4);
            String tag2 = ch.basicConsume(queue, true, newCollector(ch, after));
            Delivery extra = after.poll(QUIET_MS, TimeUnit.MILLISECONDS);
            check(extra == null,
                  "acked message was redelivered: " + text(extra));
            ch.basicCancel(tag2);
            return "3 messages consumed and multiple-acked; a second consumer "
                   + "received nothing";
        }
    }

    /// `basic.nack(requeue=true)` puts the message back and it is redelivered
    /// with the redelivered flag set; a final ack settles it for good.
    private static String nackRequeueRedelivers() throws Exception {
        try (Connection conn = open("nack");
             Channel ch = conn.createChannel()) {
            String queue = ch.queueDeclare("q.nack.java." + NONCE, false, true,
                                           true, null).getQueue();
            ch.basicPublish("", queue, null, bytes("retry-me"));

            GetResponse first = getOne(ch, queue, false);
            eq("retry-me", body(first), "first delivery body");
            check(!first.getEnvelope().isRedeliver(),
                  "first delivery must not be flagged redelivered");
            ch.basicNack(first.getEnvelope().getDeliveryTag(), false, true);

            GetResponse again = pollGet(ch, queue, false);
            check(again != null, "nack(requeue=true) did not requeue the "
                                 + "message");
            eq("retry-me", body(again), "redelivered body");
            check(again.getEnvelope().isRedeliver(),
                  "redelivered message must carry redelivered=true");
            ch.basicAck(again.getEnvelope().getDeliveryTag(), false);
            expectNone(ch, queue);
            return "nack(requeue=true) redelivered the same body with the "
                   + "redelivered flag, then the ack settled it";
        }
    }

    /// `confirm.select` makes every publish acked by the broker; the sequence
    /// numbers advance and all bodies are readable after the confirms.
    private static String publisherConfirm() throws Exception {
        try (Connection conn = open("confirm");
             Channel ch = conn.createChannel()) {
            String queue = ch.queueDeclare().getQueue();
            ch.confirmSelect();
            eqLong(1L, ch.getNextPublishSeqNo(), "sequence before any publish");
            ch.basicPublish("", queue, null, bytes("c1"));
            eqLong(2L, ch.getNextPublishSeqNo(), "sequence after publish 1");
            ch.basicPublish("", queue, null, bytes("c2"));
            eqLong(3L, ch.getNextPublishSeqNo(), "sequence after publish 2");
            ch.basicPublish("", queue, null, bytes("c3"));
            eqLong(4L, ch.getNextPublishSeqNo(), "sequence after publish 3");
            ch.waitForConfirmsOrDie(5000L);
            eq("c1", body(getOne(ch, queue)), "confirmed body 1");
            eq("c2", body(getOne(ch, queue)), "confirmed body 2");
            eq("c3", body(getOne(ch, queue)), "confirmed body 3");
            expectNone(ch, queue);
            return "3 publishes confirmed by the broker with sequence 1..4 and "
                   + "all bodies readable";
        }
    }

    /// A wrong password is refused at the connection level and does not take
    /// the broker down: good credentials still work afterwards.
    private static String badCredentialsRefused() throws Exception {
        ConnectionFactory bad = factory();
        bad.setPassword("definitely-not-guest");
        Connection accepted = null;
        try {
            accepted = bad.newConnection("bad-credentials");
            throw new AssertionError("wrong password was accepted");
        } catch (AuthenticationFailureException expected) {
            // The broker sent connection.close 403 ACCESS_REFUSED, which the
            // client maps to AuthenticationFailureException. This is the
            // assertion: the credential was refused, not silently allowed.
        } catch (java.io.IOException e) {
            String message = String.valueOf(e.getMessage());
            check(message.contains("ACCESS_REFUSED") || message.contains("403"),
                  "unexpected failure for a wrong password: " + e);
        } finally {
            if (accepted != null && accepted.isOpen()) {
                accepted.close();
            }
        }

        try (Connection conn = open("good-after-bad");
             Channel ch = conn.createChannel()) {
            String queue = ch.queueDeclare().getQueue();
            ch.basicPublish("", queue, null, bytes("after-refusal"));
            eq("after-refusal", body(getOne(ch, queue)),
               "publish/consume after the refused connection");
        }
        return "wrong password refused with ACCESS_REFUSED and the broker kept "
               + "serving good credentials";
    }

    /// Every basic property the client sets survives the publish/get round
    /// trip, including a mixed-type headers table.
    private static String propertiesRoundtrip() throws Exception {
        try (Connection conn = open("properties");
             Channel ch = conn.createChannel()) {
            String queue = ch.queueDeclare().getQueue();
            Map<String, Object> headers = new LinkedHashMap<>();
            headers.put("trace", "abc");
            headers.put("attempt", 3);
            headers.put("flag", true);
            Date timestamp = new Date(1700000000000L);
            AMQP.BasicProperties sent = new AMQP.BasicProperties.Builder()
                .contentType("application/json")
                .contentEncoding("utf-8")
                .headers(headers)
                .deliveryMode(2)
                .priority(5)
                .correlationId("corr-1")
                .replyTo("reply.queue")
                .expiration("60000")
                .messageId("msg-1")
                .timestamp(timestamp)
                .type("event")
                .userId(USER)
                .appId("java-conformance")
                .build();
            String payload = "{\"ok\":true}";
            ch.basicPublish("", queue, sent, bytes(payload));

            GetResponse response = getOne(ch, queue);
            eq(payload, body(response), "payload");
            AMQP.BasicProperties got = response.getProps();
            eq("application/json", got.getContentType(), "content-type");
            eq("utf-8", got.getContentEncoding(), "content-encoding");
            eqInt(2, got.getDeliveryMode(), "delivery-mode");
            eqInt(5, got.getPriority(), "priority");
            eq("corr-1", got.getCorrelationId(), "correlation-id");
            eq("reply.queue", got.getReplyTo(), "reply-to");
            eq("60000", got.getExpiration(), "expiration");
            eq("msg-1", got.getMessageId(), "message-id");
            check(got.getTimestamp() != null, "timestamp was dropped");
            eqLong(timestamp.getTime(), got.getTimestamp().getTime(),
                   "timestamp (seconds precision)");
            eq("event", got.getType(), "type");
            eq(USER, got.getUserId(), "user-id");
            eq("java-conformance", got.getAppId(), "app-id");
            Map<String, Object> gotHeaders = got.getHeaders();
            check(gotHeaders != null, "headers table was dropped");
            eq("abc", String.valueOf(gotHeaders.get("trace")),
               "header trace");
            eqInt(3, (Integer) gotHeaders.get("attempt"), "header attempt");
            eq(Boolean.TRUE, gotHeaders.get("flag"), "header flag");
            return "content-type/encoding, delivery-mode, priority, "
                   + "correlation-id, reply-to, expiration, message-id, "
                   + "timestamp, type, user-id, app-id and a 3-entry headers "
                   + "table all round-tripped";
        }
    }

    // ---------------------------------------------------------------------
    // Client helpers
    // ---------------------------------------------------------------------

    private static ConnectionFactory factory() {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setUsername(USER);
        factory.setPassword(PASS);
        factory.setVirtualHost("/");
        factory.setConnectionTimeout(15000);
        factory.setHandshakeTimeout(15000);
        factory.setShutdownTimeout(5000);
        /// The client's own automatic recovery would re-open channels on a
        /// broker-initiated close and hide the negative assertions; this suite
        /// tests the broker, not the client's recovery layer.
        factory.setAutomaticRecoveryEnabled(false);
        factory.setTopologyRecoveryEnabled(false);
        return factory;
    }

    private static Connection open(String name) throws Exception {
        return factory().newConnection(name);
    }

    private static DefaultConsumer newCollector(Channel ch,
                                                BlockingQueue<Delivery> inbox) {
        return new DefaultConsumer(ch) {
            @Override
            public void handleDelivery(String consumerTag, Envelope envelope,
                                       AMQP.BasicProperties properties,
                                       byte[] body) {
                inbox.add(new Delivery(envelope, properties, body));
            }
        };
    }

    private static Delivery take(BlockingQueue<Delivery> inbox, String what)
            throws InterruptedException {
        Delivery delivery = inbox.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        if (delivery == null) {
            throw new AssertionError("timed out waiting for " + what);
        }
        return delivery;
    }

    private static GetResponse getOne(Channel ch, String queue)
            throws Exception {
        return getOne(ch, queue, true);
    }

    private static GetResponse getOne(Channel ch, String queue, boolean autoAck)
            throws Exception {
        GetResponse response = pollGet(ch, queue, autoAck);
        if (response == null) {
            throw new AssertionError("no message on " + queue + " within "
                                     + POLL_TIMEOUT_MS + " ms");
        }
        return response;
    }

    /// `basic.get' is level-triggered: poll until the broker has stored and
    /// routed the message (publish is asynchronous on the wire) or the budget
    /// runs out. Returns null instead of throwing so a "nothing arrives" case
    /// can assert the null.
    private static GetResponse pollGet(Channel ch, String queue,
                                       boolean autoAck) throws Exception {
        long deadline = System.currentTimeMillis() + POLL_TIMEOUT_MS;
        while (System.currentTimeMillis() < deadline) {
            GetResponse response = ch.basicGet(queue, autoAck);
            if (response != null) {
                return response;
            }
            Thread.sleep(20L);
        }
        return null;
    }

    private static void expectNone(Channel ch, String queue) throws Exception {
        GetResponse response = pollGet(ch, queue, true);
        check(response == null,
              "unexpected extra message on " + queue + ": "
              + (response == null ? "<none>" : body(response)));
    }

    private static int waitMessageCount(Channel ch, String queue, int want)
            throws Exception {
        long deadline = System.currentTimeMillis() + POLL_TIMEOUT_MS;
        int last = -1;
        while (System.currentTimeMillis() < deadline) {
            last = ch.queueDeclarePassive(queue).getMessageCount();
            if (last == want) {
                return last;
            }
            Thread.sleep(20L);
        }
        return last;
    }

    private static int channelCloseCode(ShutdownSignalException e) {
        Object reason = e.getReason();
        if (reason instanceof AMQP.Channel.Close) {
            return ((AMQP.Channel.Close) reason).getReplyCode();
        }
        throw new AssertionError("expected a channel.close reason, got "
                                 + reason);
    }

    /// `queue.declarePassive' reports a channel-level error as an IOException
    /// whose cause is the ShutdownSignalException (only connection-level
    /// failures surface as the exception itself), so walk the cause chain.
    private static ShutdownSignalException shutdownCause(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof ShutdownSignalException) {
                return (ShutdownSignalException) t;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return null;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String body(GetResponse response) {
        return new String(response.getBody(), StandardCharsets.UTF_8);
    }

    private static String text(Delivery delivery) {
        return delivery == null
            ? "<none>"
            : new String(delivery.getBody(), StandardCharsets.UTF_8);
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void eq(Object want, Object got, String what) {
        if (want == null ? got != null : !want.equals(got)) {
            throw new AssertionError(what + ": want <" + want + "> got <"
                                     + got + ">");
        }
    }

    private static void eqInt(int want, Integer got, String what) {
        if (got == null || got != want) {
            throw new AssertionError(what + ": want <" + want + "> got <"
                                     + got + ">");
        }
    }

    private static void eqLong(long want, long got, String what) {
        if (want != got) {
            throw new AssertionError(what + ": want <" + want + "> got <"
                                     + got + ">");
        }
    }
}

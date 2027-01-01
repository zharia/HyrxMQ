import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.AMQP;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManagerFactory;
import java.io.FileInputStream;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;

/*
 * Java AMQP interop gate for HyrxMQ (M8.1).
 *
 * Drives the real com.rabbitmq:amqp-client against localhost:${HYRX_PORT}
 * (default 5672), admin/password, vhost "/". Verifies connect, exchange/queue
 * declare + bind, 10 publishes consumed back byte-for-byte, publisher confirms
 * and basic.return for a mandatory unroutable publish.
 *
 * Single-file (no package declaration). Prints JAVA_INTEROP=PASS or
 * JAVA_INTEROP=FAIL; exits 0 only on full PASS.
 */
public class JavaInterop {

    static final String HOST = System.getenv().getOrDefault("HYRX_HOST", "127.0.0.1");
    static final int PORT = Integer.parseInt(System.getenv().getOrDefault("HYRX_PORT", "5672"));
    static final String USER = System.getenv().getOrDefault("HYRX_USER", "admin");
    static final String PASS = System.getenv().getOrDefault("HYRX_PASS", "password");
    static final String VHOST = "/";

    static final String EXCH = "java-ex";
    static final String QUEUE = "java-q";
    static final String GET_QUEUE = "java-get-q";
    static final String GET_BODY = "java-basic-get-body";
    static final String RK = "java-key";
    static final String UNROUTABLE_RK = "java-no-route";
    static final String MSG_PREFIX = "java-msg-";
    static final int N = 10;

    static final List<String> failures = new ArrayList<>();
    static final List<String> notes = new ArrayList<>();

    static void note(String m) {
        notes.add(m);
    }

    static void fail(String m) {
        failures.add(m);
    }

    static SSLContext buildClientTlsContext() throws Exception {
        String caPath = System.getenv("HYRX_TLS_CA");
        String identityPath = System.getenv("HYRX_TLS_PKCS12");
        String password = System.getenv().getOrDefault("HYRX_TLS_PKCS12_PASSWORD", "hyrxmq-ci");
        if (caPath == null || identityPath == null) {
            throw new IllegalStateException("HYRX_TLS_CA and HYRX_TLS_PKCS12 are required for TLS");
        }
        CertificateFactory certificates = CertificateFactory.getInstance("X.509");
        X509Certificate trustAnchor;
        try (FileInputStream input = new FileInputStream(caPath)) {
            trustAnchor = (X509Certificate) certificates.generateCertificate(input);
        }
        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        trustStore.setCertificateEntry("hyrxmq-test-ca", trustAnchor);
        TrustManagerFactory trustManagers = TrustManagerFactory.getInstance(
                TrustManagerFactory.getDefaultAlgorithm());
        trustManagers.init(trustStore);

        KeyStore identity = KeyStore.getInstance("PKCS12");
        try (FileInputStream input = new FileInputStream(identityPath)) {
            identity.load(input, password.toCharArray());
        }
        KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(
                KeyManagerFactory.getDefaultAlgorithm());
        keyManagers.init(identity, password.toCharArray());

        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagers.getKeyManagers(), trustManagers.getTrustManagers(), null);
        return context;
    }

    static void probeInFlightDisconnect(ConnectionFactory factory) {
        // Disable the Java client's default recovery for this probe: the test
        // must observe broker-side requeue on a replacement connection, not
        // have the original client silently restore its consumer first.
        factory.setAutomaticRecoveryEnabled(false);
        Connection first = null;
        Connection second = null;
        try {
            first = factory.newConnection();
            Channel firstChannel = first.createChannel();
            final String queue = "java-inflight-" + java.util.UUID.randomUUID();
            final byte[] body = "java-inflight-redelivery".getBytes(StandardCharsets.UTF_8);
            firstChannel.queueDeclare(queue, false, false, false, (Map<String, Object>) null);
            final BlockingQueue<Boolean> received = new LinkedBlockingQueue<>();
            final AtomicReference<byte[]> firstBody = new AtomicReference<>();
            firstChannel.basicConsume(queue, false, new DefaultConsumer(firstChannel) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope,
                                           AMQP.BasicProperties properties, byte[] deliveryBody)
                        throws java.io.IOException {
                    firstBody.set(deliveryBody.clone());
                    // Deliberately do not acknowledge. Connection loss must requeue it.
                    received.add(envelope.isRedeliver());
                }
            });
            firstChannel.basicPublish("", queue, null, body);
            Boolean alreadyRedelivered = received.poll(10, TimeUnit.SECONDS);
            if (alreadyRedelivered == null) {
                throw new IllegalStateException("first unacknowledged delivery timed out");
            }
            if (!java.util.Arrays.equals(firstBody.get(), body)) {
                throw new IllegalStateException("first delivery body mismatch");
            }

            // Abort the transport without sending basic.ack or connection.close.
            first.abort();
            Thread.sleep(150);

            second = factory.newConnection();
            Channel secondChannel = second.createChannel();
            GetResponse recovered = null;
            long deadline = System.currentTimeMillis() + 10000;
            while (recovered == null && System.currentTimeMillis() < deadline) {
                recovered = secondChannel.basicGet(queue, false);
                if (recovered == null) Thread.sleep(100);
            }
            if (recovered == null) {
                throw new IllegalStateException("unacknowledged message was not requeued");
            }
            if (!java.util.Arrays.equals(recovered.getBody(), body)) {
                throw new IllegalStateException("redelivered body mismatch");
            }
            if (!recovered.getEnvelope().isRedeliver()) {
                throw new IllegalStateException("redelivered flag was not set after socket loss");
            }
            secondChannel.basicAck(recovered.getEnvelope().getDeliveryTag(), false);
            secondChannel.queueDelete(queue);
            secondChannel.close();
            note("in-flight disconnect PASS (unacked delivery requeued with redelivered=true after socket abort)");
        } catch (Exception e) {
            fail("in-flight disconnect: " + e.getClass().getSimpleName() + ": " + e.getMessage());
        } finally {
            if (first != null) {
                try { first.abort(); } catch (Exception ignored) {}
            }
            if (second != null) {
                try { second.close(); } catch (Exception ignored) {}
            }
        }
    }

    public static void main(String[] args) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USER);
        factory.setPassword(PASS);
        factory.setVirtualHost(VHOST);
        factory.setConnectionTimeout(10000);
        try {
            if ("true".equalsIgnoreCase(System.getenv().getOrDefault("HYRX_TLS_ENABLED", "false"))) {
                factory.useSslProtocol(buildClientTlsContext());
            }
        } catch (Exception e) {
            throw new RuntimeException("unable to initialise TLS client context", e);
        }
        factory.setRequestedHeartbeat(2);

        Connection conn = null;
        try {
            conn = factory.newConnection();
            note("connected as " + USER + "@" + HOST + ":" + PORT + " vhost=" + VHOST);

            Channel ch = conn.createChannel();
            ch.exchangeDeclare(EXCH, "direct", false, true, (Map<String, Object>) null);
            ch.queueDeclare(QUEUE, false, true, true, (Map<String, Object>) null);
            ch.queueBind(QUEUE, EXCH, RK);
            note("declared direct '" + EXCH + "', queue '" + QUEUE + "', bind '" + RK + "'");
            // Remain idle for >2 negotiated heartbeat intervals, then issue
            // an RPC to prove that the same channel survived server heartbeats.
            Thread.sleep(5500);
            if (!conn.isOpen() || !ch.isOpen()) {
                fail("connection/channel closed during negotiated heartbeat idle window");
            } else {
                ch.queueDeclarePassive(QUEUE);
                note("heartbeat liveness PASS (2s negotiated; 5.5s idle; passive queue RPC succeeded)");
            }

            ch.basicQos(10);
            note("basic.qos prefetch=10 OK");
            ch.confirmSelect();

            final BlockingQueue<String> received = new LinkedBlockingQueue<>();
            ch.basicConsume(QUEUE, false, new DefaultConsumer(ch) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope,
                                           AMQP.BasicProperties properties, byte[] body) throws java.io.IOException {
                    received.add(new String(body, StandardCharsets.UTF_8));
                    ch.basicAck(envelope.getDeliveryTag(), false);
                }
            });

            for (int i = 1; i <= N; i++) {
                ch.basicPublish(EXCH, RK, null, (MSG_PREFIX + i).getBytes(StandardCharsets.UTF_8));
            }
            note("published " + N + " messages on '" + RK + "'");

            ch.waitForConfirmsOrDie(10000);
            note("publisher confirms OK (broker acked all " + N + ")");

            int consumed = 0;
            for (int i = 1; i <= N; i++) {
                String expected = MSG_PREFIX + i;
                String got = received.poll(10, TimeUnit.SECONDS);
                if (got != null) consumed++;
                if (!expected.equals(got)) {
                    fail("body mismatch at index " + (i - 1) + ": expected "
                            + quote(expected) + ", got " + quote(got));
                }
            }
            if (failures.isEmpty()) {
                note("consumed " + consumed + " messages, bodies verified");
            }

            // ---- basic.get and get-empty on a queue without a consumer ----
            ch.queueDeclare(GET_QUEUE, false, true, true, (Map<String, Object>) null);
            ch.basicPublish("", GET_QUEUE, null, GET_BODY.getBytes(StandardCharsets.UTF_8));
            GetResponse get = ch.basicGet(GET_QUEUE, false);
            if (get == null) {
                fail("basic.get returned empty after publish");
            } else {
                String getBody = new String(get.getBody(), StandardCharsets.UTF_8);
                if (!GET_BODY.equals(getBody)) {
                    fail("basic.get body mismatch: expected " + quote(GET_BODY) + ", got " + quote(getBody));
                }
                ch.basicAck(get.getEnvelope().getDeliveryTag(), false);
                if (ch.basicGet(GET_QUEUE, false) != null) {
                    fail("basic.get did not return empty after ack");
                } else {
                    note("basic.get body verified, acked, then get-empty verified");
                }
            }

            // ---- basic.qos prefetch enforcement with outstanding deliveries ----
            final String qosQueue = "java-qos-enforcement-q";
            ch.basicQos(1);
            ch.queueDeclare(qosQueue, false, true, true, (Map<String, Object>) null);
            final BlockingQueue<Long> qosTags = new LinkedBlockingQueue<>();
            String qosConsumer = ch.basicConsume(qosQueue, false, new DefaultConsumer(ch) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope,
                                           AMQP.BasicProperties properties, byte[] body) {
                    qosTags.add(envelope.getDeliveryTag());
                }
            });
            for (int i = 1; i <= 3; i++) {
                ch.basicPublish("", qosQueue, null, ("java-qos-" + i).getBytes(StandardCharsets.UTF_8));
            }
            ch.waitForConfirmsOrDie(10000);
            Long qosFirst = qosTags.poll(5, TimeUnit.SECONDS);
            if (qosFirst == null) {
                fail("prefetch=1 did not deliver first message");
            } else {
                Long premature = qosTags.poll(500, TimeUnit.MILLISECONDS);
                if (premature != null) fail("prefetch=1 allowed a second unacked delivery");
                ch.basicAck(qosFirst, false);
                Long qosSecond = qosTags.poll(5, TimeUnit.SECONDS);
                if (qosSecond == null) {
                    fail("prefetch=1 did not release second delivery after ack");
                } else {
                    ch.basicAck(qosSecond, false);
                    Long qosThird = qosTags.poll(5, TimeUnit.SECONDS);
                    if (qosThird == null) fail("prefetch=1 did not release third delivery after ack");
                    else ch.basicAck(qosThird, false);
                }
            }
            ch.basicCancel(qosConsumer);
            note("basic.qos prefetch=1 enforcement probe completed");

            // ---- basic.nack(requeue=true) and redelivery flag ----
            final String nackQueue = "java-nack-q";
            final String nackBody = "java-nack-redelivery";
            ch.queueDeclare(nackQueue, false, true, true, (Map<String, Object>) null);
            ch.basicPublish("", nackQueue, null, nackBody.getBytes(StandardCharsets.UTF_8));
            GetResponse firstNack = ch.basicGet(nackQueue, false);
            if (firstNack == null) {
                fail("nack basic.get returned empty after publish");
            } else {
                ch.basicNack(firstNack.getEnvelope().getDeliveryTag(), false, true);
                GetResponse redelivery = ch.basicGet(nackQueue, false);
                if (redelivery == null) {
                    fail("basic.nack(requeue=true) did not requeue message");
                } else {
                    String redeliveredBody = new String(redelivery.getBody(), StandardCharsets.UTF_8);
                    if (!nackBody.equals(redeliveredBody)) fail("nack redelivery body mismatch");
                    if (!redelivery.getEnvelope().isRedeliver()) fail("nack redelivery flag was not set");
                    ch.basicAck(redelivery.getEnvelope().getDeliveryTag(), false);
                    note("basic.nack(requeue=true) redelivered the same body with redelivered=true");
                }
            }

            // ---- basic.reject(requeue=true) and redelivery flag ----
            final String rejectQueue = "java-reject-q";
            final String rejectBody = "java-reject-redelivery";
            ch.queueDeclare(rejectQueue, false, true, true, (Map<String, Object>) null);
            ch.basicPublish("", rejectQueue, null, rejectBody.getBytes(StandardCharsets.UTF_8));
            GetResponse firstReject = ch.basicGet(rejectQueue, false);
            if (firstReject == null) {
                fail("reject basic.get returned empty after publish");
            } else {
                ch.basicReject(firstReject.getEnvelope().getDeliveryTag(), true);
                GetResponse redelivery = ch.basicGet(rejectQueue, false);
                if (redelivery == null) {
                    fail("basic.reject(requeue=true) did not requeue message");
                } else {
                    String redeliveredBody = new String(redelivery.getBody(), StandardCharsets.UTF_8);
                    if (!rejectBody.equals(redeliveredBody)) fail("reject redelivery body mismatch");
                    if (!redelivery.getEnvelope().isRedeliver()) fail("reject redelivery flag was not set");
                    ch.basicAck(redelivery.getEnvelope().getDeliveryTag(), false);
                    note("basic.reject(requeue=true) redelivered the same body with redelivered=true");
                }
            }

            // ---- basic.return for a mandatory unroutable publish ----
            final AtomicReference<AMQP.BasicProperties> returnedProps = new AtomicReference<>();
            final AtomicReference<Integer> returnedCode = new AtomicReference<>();
            ch.addReturnListener((replyCode, replyText, exchange, routingKey, properties, body) -> {
                returnedCode.set(replyCode);
                returnedProps.set(properties);
            });

            ch.basicPublish(EXCH, UNROUTABLE_RK, true, null, "java-unroutable".getBytes(StandardCharsets.UTF_8));

            long deadline = System.currentTimeMillis() + 5000;
            while (returnedCode.get() == null && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            if (returnedCode.get() != null) {
                note("basic.return received for '" + UNROUTABLE_RK + "' (replyCode=" + returnedCode.get() + ")");
            } else {
                fail("basic.return not received for mandatory unroutable publish");
            }
            // ---- two independent consumers on one connection ----
            Channel mcCh = conn.createChannel();
            final String mcQueue = "java-multiple-consumers-q";
            mcCh.queueDeclare(mcQueue, false, true, true, (Map<String, Object>) null);
            final BlockingQueue<String> mcSeen = new LinkedBlockingQueue<>();
            mcCh.basicQos(1);
            String mcA = mcCh.basicConsume(mcQueue, false, new DefaultConsumer(mcCh) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope,
                                           AMQP.BasicProperties properties, byte[] body) throws java.io.IOException {
                    mcCh.basicAck(envelope.getDeliveryTag(), false);
                    mcSeen.add("a");
                }
            });
            String mcB = mcCh.basicConsume(mcQueue, false, new DefaultConsumer(mcCh) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope,
                                           AMQP.BasicProperties properties, byte[] body) throws java.io.IOException {
                    mcCh.basicAck(envelope.getDeliveryTag(), false);
                    mcSeen.add("b");
                }
            });
            int seenA = 0;
            int seenB = 0;
            // Publish one at a time and observe the acknowledgement callback
            // before sending the next item. This tests server dispatch fairness
            // rather than client-side prefetch/burst scheduling.
            for (int i = 0; i < 6; i++) {
                mcCh.basicPublish("", mcQueue, null, ("java-mc-" + i).getBytes(StandardCharsets.UTF_8));
                String who = mcSeen.poll(10, TimeUnit.SECONDS);
                if ("a".equals(who)) seenA++;
                else if ("b".equals(who)) seenB++;
                else break;
            }
            if (seenA > 0 && seenB > 0 && seenA + seenB == 6) {
                note("multiple consumers per connection PASS (same connection/channel; a="
                        + seenA + ", b=" + seenB + ")");
            } else {
                fail("multiple consumers did not both receive work (a=" + seenA + ", b=" + seenB + ")");
            }
            mcCh.basicCancel(mcA);
            mcCh.basicCancel(mcB);
            mcCh.close();

            // ---- channel transactions: staged publish, commit and rollback ----
            Channel txCh = conn.createChannel();
            final String txQueue = "java-transactions-q";
            txCh.queueDeclare(txQueue, false, true, true, (Map<String, Object>) null);
            txCh.txSelect();
            txCh.basicPublish("", txQueue, null, "java-tx-commit".getBytes(StandardCharsets.UTF_8));
            if (txCh.basicGet(txQueue, false) != null) {
                fail("transaction publish became visible before tx.commit");
            }
            txCh.txCommit();
            GetResponse committed = txCh.basicGet(txQueue, false);
            if (committed == null || !"java-tx-commit".equals(
                    new String(committed.getBody(), StandardCharsets.UTF_8))) {
                fail("tx.commit did not make staged publish visible");
            } else {
                txCh.basicAck(committed.getEnvelope().getDeliveryTag(), false);
            }
            txCh.basicPublish("", txQueue, null, "java-tx-rollback".getBytes(StandardCharsets.UTF_8));
            txCh.txRollback();
            if (txCh.basicGet(txQueue, false) != null) {
                fail("tx.rollback left staged publish visible");
            } else {
                note("transactions PASS (staging hidden, commit visible, rollback discarded)");
            }
            txCh.close();

        } catch (Exception e) {
            fail("fatal: " + e.getClass().getSimpleName() + ": " + e.getMessage());
        } finally {
            if (conn != null) {
                try {
                    conn.close();
                } catch (Exception ignored) {
                    /* broker teardown is the runner's job */
                }
            }
        }

        if (!"1".equals(System.getenv("HYRX_SKIP_INFLIGHT_DISCONNECT"))) {
            probeInFlightDisconnect(factory);
        }

        for (String n : notes) {
            System.out.println("  " + n);
        }
        if (failures.isEmpty()) {
            System.out.println("JAVA_INTEROP=PASS");
        } else {
            System.out.println("JAVA_INTEROP=FAIL");
            for (String f : failures) {
                System.out.println("  " + f);
            }
            System.exit(1);
        }
    }

    static String quote(String s) {
        return s == null ? "null" : "\"" + s + "\"";
    }
}
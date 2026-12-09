package com.babelqueue.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.SubscriptionType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * ADR-0044 decision 2: a terminal drop (no dead-letter producer) writes exactly one WARNING record carrying
 * {@code reason}, {@code meta_id}, {@code trace_id}, {@code queue} and {@code attempts}, for each of the three
 * reasons ({@code exhausted}, {@code unknown_urn}, {@code dead_letter_disabled}). The consumer logs through
 * {@link System.Logger}, which the JDK routes to {@code java.util.logging} here, so a JUL handler captures it.
 */
class PulsarTerminalDropLogTest {

    private static final String URN = "urn:babel:orders:created";
    private static final String TRACE = "trace-drop-1";

    private final List<LogRecord> records = new ArrayList<>();
    private final Logger logger = Logger.getLogger(PulsarConsumer.class.getName());
    private Handler handler;
    private Level previousLevel;

    @BeforeEach
    void captureLog() {
        previousLevel = logger.getLevel();
        logger.setLevel(Level.ALL);
        handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        logger.addHandler(handler);
    }

    @AfterEach
    void releaseLog() {
        logger.removeHandler(handler);
        logger.setLevel(previousLevel);
    }

    private static Envelope envelope(String urn, int attempts) {
        Envelope base = EnvelopeCodec.make(urn, Map.of("order_id", 1), "orders", TRACE);
        return new Envelope(base.job(), base.traceId(), base.data(), base.meta(), attempts, base.deadLetter());
    }

    private static Message<byte[]> message(String body, int redeliveryCount, Map<String, String> properties) {
        @SuppressWarnings("unchecked")
        Message<byte[]> msg = mock(Message.class);
        when(msg.getValue()).thenReturn(body.getBytes(StandardCharsets.UTF_8));
        when(msg.getRedeliveryCount()).thenReturn(redeliveryCount);
        when(msg.getProperties()).thenReturn(properties);
        when(msg.getTopicName()).thenReturn("persistent://public/default/orders");
        return msg;
    }

    @SuppressWarnings("unchecked")
    private static Consumer<byte[]> consumerWith(Message<byte[]> message) throws Exception {
        Consumer<byte[]> consumer = mock(Consumer.class);
        when(consumer.receive(anyInt(), any())).thenReturn(message);
        return consumer;
    }

    private String onlyWarning() {
        assertEquals(1, records.size(), records.toString());
        LogRecord record = records.get(0);
        assertEquals(Level.WARNING, record.getLevel());
        return record.getMessage();
    }

    private static void assertFields(String text, String reason, String metaId, String traceId, String queue,
            String attempts) {
        assertTrue(text.contains("reason=" + reason + " meta_id=" + metaId + " trace_id=" + traceId
            + " queue=" + queue + " attempts=" + attempts), text);
    }

    @Test
    void failedHandlerThatExhaustedItsAttemptsLogsExhausted() throws Exception {
        Envelope env = envelope(URN, 2);
        Message<byte[]> message = message(EnvelopeCodec.encode(env), 0, Map.of());
        Consumer<byte[]> consumer = consumerWith(message);

        PulsarConsumer.builder(consumer).subscriptionType(SubscriptionType.Shared)
            .handler(URN, (e, m) -> { throw new IllegalStateException("boom"); }).build().poll();

        assertFields(onlyWarning(), "exhausted", env.meta().id(), TRACE, "orders", "3");
        verify(consumer).acknowledge(message);
    }

    @Test
    void unmappedUrnThatExhaustedItsAttemptsLogsUnknownUrn() throws Exception {
        Envelope env = envelope("urn:babel:unmapped:event", 2);
        Message<byte[]> message = message(EnvelopeCodec.encode(env), 0, Map.of());
        Consumer<byte[]> consumer = consumerWith(message);

        PulsarConsumer.builder(consumer).subscriptionType(SubscriptionType.Shared)
            .handler(URN, (e, m) -> { }).build().poll();

        assertFields(onlyWarning(), "unknown_urn", env.meta().id(), TRACE, "orders", "3");
        verify(consumer).acknowledge(message);
    }

    @Test
    void poisonBodyThatExhaustedItsAttemptsLogsExhaustedWithEmptyIds() throws Exception {
        Message<byte[]> message = message("not json at all", 2, Map.of());
        Consumer<byte[]> consumer = consumerWith(message);

        PulsarConsumer.builder(consumer).subscriptionType(SubscriptionType.Shared)
            .handler(URN, (e, m) -> { }).build().poll();

        assertFields(onlyWarning(), "exhausted", "", "", "orders", "3");
        verify(consumer).acknowledge(message);
    }

    @Test
    void versionGatedDeliveryWithDeadLetteringOffLogsDeadLetterDisabled() throws Exception {
        Message<byte[]> message = message(EnvelopeCodec.encode(envelope(URN, 0)), 0,
            Map.of("bq-schema-version", "2", "bq-attempts", "4"));
        Consumer<byte[]> consumer = consumerWith(message);

        PulsarConsumer.builder(consumer).subscriptionType(SubscriptionType.Shared)
            .handler(URN, (e, m) -> { }).build().poll();

        // The body is never decoded: no meta_id / trace_id.
        assertFields(onlyWarning(), "dead_letter_disabled", "", "", "orders", "5");
        verify(consumer).acknowledge(message);
    }

    @Test
    void aFailingLogSinkNeverReachesTheSettlePath() throws Exception {
        Handler failing = new Handler() {
            @Override
            public void publish(LogRecord record) {
                throw new IllegalStateException("sink down");
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        logger.addHandler(failing);
        try {
            Message<byte[]> message = message(EnvelopeCodec.encode(envelope(URN, 2)), 0, Map.of());
            Consumer<byte[]> consumer = consumerWith(message);

            PulsarConsumer.builder(consumer).subscriptionType(SubscriptionType.Shared)
                .handler(URN, (e, m) -> { throw new IllegalStateException("boom"); }).build().poll();

            verify(consumer).acknowledge(message);
        } finally {
            // Never leak a throwing handler: JUL stops at the first one that throws, starving later tests' capture.
            logger.removeHandler(failing);
        }
    }
}

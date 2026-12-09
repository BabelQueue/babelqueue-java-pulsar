package com.babelqueue.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.SubscriptionType;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;

/**
 * ADR-0045: a body carrying an unpaired UTF-16 surrogate escape is not a valid envelope (core 1.17.0 rejects it), so
 * it is a poison body: the handler is never called and, with a dead-letter producer, the ADR-0035 wrapper is written.
 */
class PulsarLoneSurrogateTest {

    private static final String URN = "urn:babel:orders:created";
    // The six characters \ud800 (a JSON escape for a lone high surrogate), not the surrogate itself.
    private static final String BODY = "{\"job\":\"" + URN + "\",\"trace_id\":\"t\",\"data\":{\"a\":\"\\ud800\"},"
        + "\"meta\":{\"id\":\"m\",\"queue\":\"orders\",\"schema_version\":1,\"created_at\":1},\"attempts\":0}";
    private static final String BARE = "{\"data\":{\"a\":\"\\ud800\"}}";

    private static Message<byte[]> message(String body) {
        @SuppressWarnings("unchecked")
        Message<byte[]> msg = mock(Message.class);
        when(msg.getValue()).thenReturn(body.getBytes(StandardCharsets.UTF_8));
        when(msg.getRedeliveryCount()).thenReturn(0);
        when(msg.getProperties()).thenReturn(Map.of());
        when(msg.getTopicName()).thenReturn("persistent://public/default/orders");
        return msg;
    }

    @SuppressWarnings("unchecked")
    private static Consumer<byte[]> consumerWith(Message<byte[]> message) throws Exception {
        Consumer<byte[]> consumer = mock(Consumer.class);
        when(consumer.receive(anyInt(), any())).thenReturn(message);
        return consumer;
    }

    @Test
    void loneSurrogateBodyNeverReachesTheHandlerAndIsDeadLettered() throws Exception {
        for (String body : new String[] { BARE, BODY }) {
            DeadLetterProbe dlq = new DeadLetterProbe();
            Message<byte[]> message = message(body);
            Consumer<byte[]> consumer = consumerWith(message);
            AtomicInteger handled = new AtomicInteger();

            PulsarConsumer.builder(consumer).subscriptionType(SubscriptionType.Shared)
                .handler(URN, (e, m) -> handled.incrementAndGet())
                .deadLetterProducer(dlq.producer).build().poll();

            assertEquals(0, handled.get(), body);
            assertEquals(1, dlq.sends(), body);
            assertEquals("poison", new JSONObject(dlq.lastRecord()).getJSONObject("dead_letter").getString("reason"));
            verify(consumer).acknowledge(message);
        }
    }

    @Test
    void loneSurrogateBodyWithoutDeadLetterProducerIsNotHandedToTheHandler() throws Exception {
        // BODY is a complete envelope but for the surrogate: only core 1.17.0 (ADR-0045) rejects it.
        for (String body : new String[] { BARE, BODY }) {
            Message<byte[]> message = message(body);
            Consumer<byte[]> consumer = consumerWith(message);
            AtomicInteger handled = new AtomicInteger();

            PulsarConsumer.builder(consumer).subscriptionType(SubscriptionType.Shared)
                .handler(URN, (e, m) -> handled.incrementAndGet()).build().poll();

            assertEquals(0, handled.get(), body);
            verify(consumer).negativeAcknowledge(message);
            verify(consumer, never()).acknowledge(any(Message.class));
        }
    }
}

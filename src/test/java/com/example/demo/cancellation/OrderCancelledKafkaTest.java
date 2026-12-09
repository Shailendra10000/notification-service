package com.example.demo.cancellation;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * End to end through a real (embedded) Kafka broker, with the same topics as production
 * (3 partitions each): the listener reads what shopflow publishes, suppresses a redelivery,
 * and moves what it cannot handle to order-cancelled.DLT - unusable messages at once, failed
 * notifications after their retries.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.properties.security.protocol=PLAINTEXT",
        "notification.topics.order-cancelled=order-cancelled",
        "notification.order-cancelled.retry.attempts=2",
        "notification.order-cancelled.retry.interval-ms=100"
})
@EmbeddedKafka(partitions = 3, topics = {"order-cancelled", "order-cancelled.DLT", "order-placed"})
@DirtiesContext
class OrderCancelledKafkaTest {

    @MockitoBean
    private CancellationNotifier notifier;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    @Autowired
    private EmbeddedKafkaBroker broker;

    private Consumer<String, String> dlt;

    @BeforeEach
    void readTheDlt() {
        Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "dlt-reader-" + System.nanoTime(), false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        dlt = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer()).createConsumer();
        broker.consumeFromAnEmbeddedTopic(dlt, "order-cancelled.DLT");
    }

    @AfterEach
    void close() {
        dlt.close();
    }

    private static String event(String eventId, long orderId) {
        return """
                {"eventId":"%s","eventType":"OrderCancelled","eventVersion":1,
                 "occurredAt":"2026-12-09T10:15:30Z","orderId":%d,"username":"alice","reason":"OUT_OF_STOCK"}"""
                .formatted(eventId, orderId);
    }

    /** The tests share one broker, so the DLT can hold another test's record: find ours by key. */
    private ConsumerRecord<String, String> deadLettered(String key) {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, String> record : KafkaTestUtils.getRecords(dlt, Duration.ofSeconds(1))) {
                if (key.equals(record.key())) {
                    return record;
                }
            }
        }
        throw new AssertionError("nothing with key " + key + " reached order-cancelled.DLT");
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    @Test
    void aCancellationIsNotifiedOnceAndAMalformedMessageGoesToTheDltWithoutBlocking() throws Exception {
        // Same key, so same partition: the bad record really is in front of the good one.
        kafka.send("order-cancelled", "42", "this is not json").get();
        kafka.send("order-cancelled", "42", event("k-1", 42)).get();
        kafka.send("order-cancelled", "42", event("k-1", 42)).get();   // an at-least-once redelivery

        verify(notifier, timeout(30_000)).notify(argThat(e ->
                e.orderId() == 42L && e.reason() == CancellationReason.OUT_OF_STOCK));
        verify(notifier, after(2_000).times(1)).notify(any());

        ConsumerRecord<String, String> dead = deadLettered("42");
        assertThat(dead.value()).isEqualTo("this is not json");
        assertThat(dead.key()).isEqualTo("42");
        assertThat(header(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo("order-cancelled");
        // Spring wraps listener exceptions; the cause is what the error handler classifies as
        // not retryable, and what is recorded here.
        assertThat(header(dead, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN))
                .contains("UnusableOrderCancelledException");
        assertThat(header(dead, KafkaHeaders.DLT_EXCEPTION_MESSAGE)).contains("not valid JSON");
    }

    @Autowired
    private org.springframework.context.ApplicationContext context;

    /** order-placed has no DLT topic and no ACL to write one: it must not get this handling. */
    @Test
    void onlyTheOrderCancelledListenerDeadLetters() {
        Object defaultFactory = context.getBean("kafkaListenerContainerFactory");
        Object cancelledFactory = context.getBean("orderCancelledContainerFactory");

        assertThat(org.springframework.test.util.ReflectionTestUtils.getField(defaultFactory, "commonErrorHandler"))
                .as("Boot's default factory, used by order-placed")
                .isNull();
        assertThat(org.springframework.test.util.ReflectionTestUtils.getField(cancelledFactory, "commonErrorHandler"))
                .isInstanceOf(org.springframework.kafka.listener.DefaultErrorHandler.class);
    }

    @Test
    void aNotificationThatKeepsFailingIsRetriedThenDeadLettered() throws Exception {
        doThrow(new IllegalStateException("provider down")).when(notifier).notify(any());

        kafka.send("order-cancelled", "77", event("k-77", 77)).get();

        ConsumerRecord<String, String> dead = deadLettered("77");
        assertThat(dead.value()).contains("\"eventId\":\"k-77\"");
        assertThat(header(dead, KafkaHeaders.DLT_EXCEPTION_MESSAGE)).contains("provider down");
        // 1 attempt + 2 retries. Each retry got through the duplicate check because a failed
        // attempt forgets its eventId.
        verify(notifier, times(3)).notify(any());
    }
}

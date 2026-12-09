package com.example.demo.cancellation;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * End to end through a real (embedded) Kafka broker: the listener is subscribed to the configured
 * topic, in the service's consumer group, and reads the String value shopflow publishes. A bad
 * message ahead of a good one does not block the partition.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.properties.security.protocol=PLAINTEXT",
        "notification.topics.order-cancelled=order-cancelled"
})
@EmbeddedKafka(partitions = 1, topics = {"order-cancelled", "order-placed"})
class OrderCancelledKafkaTest {

    @MockitoBean
    private CancellationNotifier notifier;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    @Test
    void aPublishedCancellationReachesTheNotifierEvenBehindAMalformedMessage() throws Exception {
        // Keyed by order id, as shopflow does.
        kafka.send("order-cancelled", "41", "this is not json").get();
        kafka.send("order-cancelled", "42", """
                {"eventId":"k-1","eventType":"OrderCancelled","eventVersion":1,
                 "occurredAt":"2026-12-09T10:15:30Z","orderId":42,"username":"alice","reason":"OUT_OF_STOCK"}""").get();
        // The same event again, as an at-least-once redelivery would.
        kafka.send("order-cancelled", "42", """
                {"eventId":"k-1","eventType":"OrderCancelled","eventVersion":1,
                 "occurredAt":"2026-12-09T10:15:30Z","orderId":42,"username":"alice","reason":"OUT_OF_STOCK"}""").get();

        verify(notifier, timeout(30_000)).notify(argThat(e ->
                e.orderId() == 42L && e.reason() == CancellationReason.OUT_OF_STOCK));
        // Give the duplicate time to arrive, then prove it was suppressed.
        verify(notifier, after(2_000).times(1)).notify(any());
    }
}

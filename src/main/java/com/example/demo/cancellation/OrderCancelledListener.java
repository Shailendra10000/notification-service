package com.example.demo.cancellation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Notifies a customer when shopflow cancels their order (SHOP-202).
 * <p>
 * Consumes OrderCancelled from the order-cancelled topic, in the same consumer group as
 * order-placed. Messages are keyed by order id, so all events for one order arrive in order.
 * <p>
 * Kafka delivers at least once, so the same event can arrive twice; {@link ProcessedEventIds}
 * suppresses repeats by eventId (within one pod - see its limitation). A message that cannot be
 * used goes to order-cancelled.DLT without retries; a failed notification is retried, then
 * dead-lettered (see OrderCancelledKafkaConfig). Neither blocks the partition for long.
 */
@Component
public class OrderCancelledListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCancelledListener.class);

    private final OrderCancelledParser parser = new OrderCancelledParser();
    private final ProcessedEventIds processed;
    private final CancellationNotifier notifier;

    public OrderCancelledListener(ProcessedEventIds processed, CancellationNotifier notifier) {
        this.processed = processed;
        this.notifier = notifier;
    }

    @KafkaListener(topics = "${notification.topics.order-cancelled}",
            containerFactory = "orderCancelledContainerFactory")
    public void onOrderCancelled(String message) {
        OrderCancelledParser.Result result = parser.parse(message);
        if (result instanceof OrderCancelledParser.Result.Accepted accepted) {
            handle(accepted.event());
        } else if (result instanceof OrderCancelledParser.Result.Skipped skipped) {
            // The body is not logged: it contains a username. Thrown so the error handler moves
            // the record to order-cancelled.DLT without retrying, instead of dropping it.
            log.warn("Unusable OrderCancelled message, sending to DLT: {}", skipped.why());
            throw new UnusableOrderCancelledException(skipped.why());
        }
    }

    private void handle(OrderCancelled event) {
        String eventId = event.eventId();
        if (eventId != null && !processed.markIfNew(eventId)) {
            log.info("Ignoring duplicate OrderCancelled {} for order {}", eventId, event.orderId());
            return;
        }
        try {
            notifier.notify(event);
        } catch (RuntimeException failed) {
            // Let Kafka's retry deliver it again, and let that retry through the duplicate check.
            if (eventId != null) {
                processed.forget(eventId);
            }
            throw failed;
        }
    }
}

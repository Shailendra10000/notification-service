package com.example.demo.cancellation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Tells the customer their order was cancelled.
 * <p>
 * Like the order-placed confirmation in OrderPlacedListener, this only logs for now: the service
 * has no email/SMS provider and no way to turn a username into contact details. Replacing the
 * body of {@link #notify} is the single change needed once it does.
 */
@Component
public class CancellationNotifier {

    private static final Logger log = LoggerFactory.getLogger(CancellationNotifier.class);

    public void notify(OrderCancelled cancellation) {
        log.info("Sending cancellation notice to {} for order {} (reason {}, cancelled at {}, eventId {})",
                cancellation.username(), cancellation.orderId(), cancellation.reason(),
                cancellation.occurredAt(), cancellation.eventId());
    }
}

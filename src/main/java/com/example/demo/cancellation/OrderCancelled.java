package com.example.demo.cancellation;

/**
 * An OrderCancelled event, after parsing and defaulting - the fields this service acts on.
 *
 * @param eventId    null only if the producer omitted it; such an event cannot be deduplicated
 * @param occurredAt as sent, an ISO-8601 instant; kept as text because it is only displayed
 */
public record OrderCancelled(
        String eventId,
        long orderId,
        String username,
        CancellationReason reason,
        String occurredAt
) {
}

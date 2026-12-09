package com.example.demo.cancellation;

/**
 * An OrderCancelled message this service cannot act on: not JSON, an eventVersion it does not
 * understand, or missing orderId/username. Retrying cannot fix it, so the error handler sends it
 * straight to order-cancelled.DLT (see OrderCancelledKafkaConfig) for someone to inspect - an
 * eventVersion 2 message, for instance, can be replayed once this service supports it.
 * <p>
 * The message is safe to log and is copied into the DLT record's headers: it never contains the
 * event body, which holds a username.
 */
public class UnusableOrderCancelledException extends RuntimeException {

    public UnusableOrderCancelledException(String why) {
        super(why);
    }
}

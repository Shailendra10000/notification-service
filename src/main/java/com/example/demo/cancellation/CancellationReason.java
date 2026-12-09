package com.example.demo.cancellation;

/**
 * Why an order was cancelled, as sent in OrderCancelled.reason by shopflow (SHOP-202).
 * <p>
 * Contract: reason is one of these names. Any unknown value must be treated as
 * CUSTOMER_REQUEST - the producer may add values later without changing eventVersion, and
 * production has already sent events whose reason was free text, or absent.
 */
public enum CancellationReason {
    CUSTOMER_REQUEST,
    OUT_OF_STOCK,
    FRAUD_SUSPECTED;

    /** Never fails: null, blank, free text and future values all read as CUSTOMER_REQUEST. */
    public static CancellationReason fromWire(String value) {
        if (value != null) {
            for (CancellationReason reason : values()) {
                if (reason.name().equals(value)) {
                    return reason;
                }
            }
        }
        return CUSTOMER_REQUEST;
    }
}

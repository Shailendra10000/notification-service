package com.example.demo.cancellation;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class OrderCancelledListenerTest {

    private static final String EVENT = """
            {"eventId":"e-1","eventType":"OrderCancelled","eventVersion":1,
             "occurredAt":"2026-12-09T10:15:30Z","orderId":42,"username":"alice","reason":"FRAUD_SUSPECTED"}""";

    private CancellationNotifier notifier;
    private OrderCancelledListener listener;

    @BeforeEach
    void setUp() {
        notifier = mock(CancellationNotifier.class);
        listener = new OrderCancelledListener(new ProcessedEventIds(100), notifier);
    }

    @Test
    void aCancellationNotifiesTheCustomer() {
        listener.onOrderCancelled(EVENT);

        ArgumentCaptor<OrderCancelled> sent = ArgumentCaptor.forClass(OrderCancelled.class);
        verify(notifier).notify(sent.capture());
        assertThat(sent.getValue().username()).isEqualTo("alice");
        assertThat(sent.getValue().orderId()).isEqualTo(42L);
        assertThat(sent.getValue().reason()).isEqualTo(CancellationReason.FRAUD_SUSPECTED);
    }

    @Test
    void aRedeliveredEventNotifiesOnlyOnce() {
        listener.onOrderCancelled(EVENT);
        listener.onOrderCancelled(EVENT);

        verify(notifier, times(1)).notify(any());
    }

    @Test
    void differentEventsForTheSameOrderAreNotTreatedAsDuplicates() {
        listener.onOrderCancelled(EVENT);
        listener.onOrderCancelled(EVENT.replace("e-1", "e-2"));

        verify(notifier, times(2)).notify(any());
    }

    @Test
    void anUnusableMessageIsRejectedAsNonRetryableSoItGoesToTheDlt() {
        assertThatThrownBy(() -> listener.onOrderCancelled("not json"))
                .isInstanceOf(UnusableOrderCancelledException.class);
        assertThatThrownBy(() -> listener.onOrderCancelled(EVENT.replace("\"eventVersion\":1", "\"eventVersion\":2")))
                .isInstanceOf(UnusableOrderCancelledException.class)
                .hasMessageContaining("unsupported eventVersion 2")
                .message().doesNotContain("alice");

        verify(notifier, never()).notify(any());
    }

    @Test
    void aFailedNotificationIsRetriedOnRedeliveryRatherThanMarkedDone() {
        doThrow(new IllegalStateException("provider down")).doNothing().when(notifier).notify(any());

        assertThatThrownBy(() -> listener.onOrderCancelled(EVENT)).isInstanceOf(IllegalStateException.class);
        listener.onOrderCancelled(EVENT);   // Kafka's retry

        verify(notifier, times(2)).notify(any());
    }

    @Test
    void anEventWithoutAnEventIdIsStillNotified() {
        listener.onOrderCancelled(EVENT.replace("\"eventId\":\"e-1\",", ""));

        verify(notifier).notify(any());
    }

    @Test
    void theDedupMemoryIsBounded() {
        ProcessedEventIds ids = new ProcessedEventIds(2);
        ids.markIfNew("a");
        ids.markIfNew("b");
        ids.markIfNew("c");   // evicts "a"

        assertThat(ids.markIfNew("a")).as("evicted, so seen as new again").isTrue();
        assertThat(ids.markIfNew("c")).isFalse();
    }
}

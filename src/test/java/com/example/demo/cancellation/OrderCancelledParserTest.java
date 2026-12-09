package com.example.demo.cancellation;

import com.example.demo.cancellation.OrderCancelledParser.Result;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** The OrderCancelled contract with shopflow (SHOP-202), as this consumer reads it. */
class OrderCancelledParserTest {

    private final OrderCancelledParser parser = new OrderCancelledParser();

    /** Exactly what shopflow sends today. */
    private static String current(String reasonJson) {
        return """
                {"eventId":"e-1","eventType":"OrderCancelled","eventVersion":1,
                 "occurredAt":"2026-12-09T10:15:30.123456Z","orderId":42,"username":"alice",
                 "reason":%s}""".formatted(reasonJson);
    }

    private OrderCancelled accepted(String message) {
        Result result = parser.parse(message);
        assertThat(result).isInstanceOf(Result.Accepted.class);
        return ((Result.Accepted) result).event();
    }

    private String skippedBecause(String message) {
        Result result = parser.parse(message);
        assertThat(result).isInstanceOf(Result.Skipped.class);
        return ((Result.Skipped) result).why();
    }

    @ParameterizedTest
    @EnumSource(CancellationReason.class)
    void eachReasonCodeIsRead(CancellationReason reason) {
        OrderCancelled event = accepted(current("\"" + reason.name() + "\""));

        assertThat(event.reason()).isEqualTo(reason);
        assertThat(event.eventId()).isEqualTo("e-1");
        assertThat(event.orderId()).isEqualTo(42L);
        assertThat(event.username()).isEqualTo("alice");
        assertThat(event.occurredAt()).isEqualTo("2026-12-09T10:15:30.123456Z");
    }

    /** The contract: new codes may appear without an eventVersion change. */
    @ParameterizedTest
    @ValueSource(strings = {"\"CHARGEBACK\"", "\"out_of_stock\"", "\"\"", "null"})
    void anUnknownReasonIsTreatedAsCustomerRequest(String reasonJson) {
        assertThat(accepted(current(reasonJson)).reason()).isEqualTo(CancellationReason.CUSTOMER_REQUEST);
    }

    @Test
    void unknownFieldsAreIgnored() {
        String withExtra = current("\"OUT_OF_STOCK\"").replace("\"orderId\"", "\"newField\":{\"a\":1},\"orderId\"");

        assertThat(accepted(withExtra).reason()).isEqualTo(CancellationReason.OUT_OF_STOCK);
    }

    /** First shape production sent (about 20:00-20:20 UTC on 2026-12-09): no version, no reason. */
    @Test
    void theOldestShapeIsAcceptedAsVersion1WithCustomerRequest() {
        OrderCancelled event = accepted("""
                {"eventId":"e-0","eventType":"OrderCancelled","occurredAt":"2026-12-09T20:05:00Z",
                 "orderId":7,"username":"bob"}""");

        assertThat(event.reason()).isEqualTo(CancellationReason.CUSTOMER_REQUEST);
        assertThat(event.orderId()).isEqualTo(7L);
    }

    /** Second shape: version 1, but the reason was customer-written free text. */
    @Test
    void aFreeTextReasonIsTreatedAsCustomerRequest() {
        assertThat(accepted(current("\"Ordered the wrong size\"")).reason())
                .isEqualTo(CancellationReason.CUSTOMER_REQUEST);
    }

    @Test
    void aNewerVersionIsSkippedRatherThanGuessedAt() {
        String v2 = current("\"OUT_OF_STOCK\"").replace("\"eventVersion\":1", "\"eventVersion\":2");

        assertThat(skippedBecause(v2)).contains("unsupported eventVersion 2");
    }

    @ParameterizedTest
    @ValueSource(strings = {"not json at all", "{\"orderId\": ", "[1,2,3]", "\"a string\"", "", "   "})
    void malformedMessagesAreSkippedNotThrown(String message) {
        assertThat(parser.parse(message)).isInstanceOf(Result.Skipped.class);
    }

    @Test
    void nullIsSkipped() {
        assertThat(parser.parse(null)).isInstanceOf(Result.Skipped.class);
    }

    @Test
    void anEventWithoutAnOrderIdOrUsernameIsSkipped() {
        assertThat(skippedBecause(current("\"OUT_OF_STOCK\"").replace("\"orderId\":42,", "")))
                .contains("orderId");
        assertThat(skippedBecause(current("\"OUT_OF_STOCK\"").replace("\"username\":\"alice\",", "")))
                .contains("username");
    }

    @Test
    void anotherEventTypeIsSkipped() {
        assertThat(skippedBecause(current("\"OUT_OF_STOCK\"").replace("OrderCancelled", "OrderPlaced")))
                .contains("eventType");
    }

    @Test
    void theSkipReasonNeverContainsTheMessageBody() {
        // Skip reasons are logged; the body holds a username.
        String v2 = current("\"OUT_OF_STOCK\"").replace("\"eventVersion\":1", "\"eventVersion\":2");

        assertThat(skippedBecause(v2)).doesNotContain("alice");
        assertThat(skippedBecause("{\"username\":\"alice\"")).doesNotContain("alice");
    }
}

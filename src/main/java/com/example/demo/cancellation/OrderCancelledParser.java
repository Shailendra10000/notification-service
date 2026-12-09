package com.example.demo.cancellation;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Reads an OrderCancelled message from shopflow (SHOP-202) into an {@link OrderCancelled}, or
 * says why it was skipped. Never throws: a message that cannot be used is skipped, not retried,
 * so one bad record cannot block its partition.
 * <p>
 * The contract, as published by shopflow's OrderEventPublisher.orderCancelled:
 * <pre>
 * {"eventId": "uuid", "eventType": "OrderCancelled", "eventVersion": 1,
 *  "occurredAt": "2026-12-09T10:15:30.123456Z", "orderId": 42, "username": "alice",
 *  "reason": "CUSTOMER_REQUEST" | "OUT_OF_STOCK" | "FRAUD_SUSPECTED"}
 * </pre>
 * Unknown fields are ignored. Two older shapes are already on the topic and are accepted:
 * one with no eventVersion and no reason, and one whose reason was free text.
 */
public class OrderCancelledParser {

    /** The highest payload version this service understands. */
    public static final int SUPPORTED_VERSION = 1;

    /** The outcome of parsing one message. */
    public sealed interface Result {
        record Accepted(OrderCancelled event) implements Result {
        }

        /** @param why safe to log: never contains the message body, which holds a username */
        record Skipped(String why) implements Result {
        }
    }

    private final ObjectMapper mapper = JsonMapper.builder().build();

    public Result parse(String message) {
        if (message == null || message.isBlank()) {
            return new Result.Skipped("empty message");
        }

        JsonNode json;
        try {
            json = mapper.readTree(message);
        } catch (JacksonException notJson) {
            return new Result.Skipped("not valid JSON");
        }
        if (json == null || !json.isObject()) {
            return new Result.Skipped("not a JSON object");
        }

        // Absent in the very first events production sent, which were version 1 in all but name.
        int version = json.has("eventVersion") ? json.get("eventVersion").asInt(-1) : 1;
        if (version < 1) {
            return new Result.Skipped("eventVersion is not a positive integer");
        }
        if (version > SUPPORTED_VERSION) {
            // A breaking change we do not understand yet. Skipped, not guessed at: acting on a
            // misread payload could notify the wrong customer.
            return new Result.Skipped("unsupported eventVersion " + version);
        }

        String type = text(json, "eventType");
        if (type != null && !type.equals("OrderCancelled")) {
            return new Result.Skipped("unexpected eventType " + type);
        }

        JsonNode orderId = json.get("orderId");
        if (orderId == null || !orderId.canConvertToLong()) {
            return new Result.Skipped("missing or non-numeric orderId");
        }
        String username = text(json, "username");
        if (username == null || username.isBlank()) {
            return new Result.Skipped("missing username");
        }

        return new Result.Accepted(new OrderCancelled(
                text(json, "eventId"),
                orderId.asLong(),
                username,
                CancellationReason.fromWire(text(json, "reason")),
                text(json, "occurredAt")));
    }

    private static String text(JsonNode json, String field) {
        JsonNode node = json.get(field);
        return node == null || node.isNull() ? null : node.asString();
    }
}

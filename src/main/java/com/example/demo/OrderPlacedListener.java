package com.example.demo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderPlacedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    // Simulates slow real work (e.g. calling an email provider). 0 = off (default).
    @Value("${SIMULATED_DELAY_MS:0}")
    private long simulatedDelayMs;

    @KafkaListener(topics = "order-placed")
    public void onOrderPlaced(String message) throws InterruptedException {
        if (simulatedDelayMs > 0) {
            Thread.sleep(simulatedDelayMs);
        }
        log.info("Sending confirmation for: {}", message);
    }
}
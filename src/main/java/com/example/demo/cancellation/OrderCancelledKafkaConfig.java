package com.example.demo.cancellation;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Retry and dead-letter handling for the order-cancelled listener only (SHOP-202).
 * <ul>
 *   <li>A notification that fails is retried {@code notification.order-cancelled.retry.attempts}
 *       times, {@code ...retry.interval-ms} apart, then published to order-cancelled.DLT.</li>
 *   <li>An {@link UnusableOrderCancelledException} is not retried: it goes to the DLT at once.</li>
 *   <li>The DLT record keeps the original partition (both topics have 3) and key, and Spring adds
 *       headers naming the original topic, offset and exception.</li>
 * </ul>
 * Retries are blocking: while one record is retried, the rest of its partition waits. With the
 * defaults (3 retries, 1 s apart) that is at most about 3 seconds.
 * <p>
 * Deliberately a separate container factory rather than the global error handler: the order-placed
 * listener uses Boot's default factory, and has no DLT topic and no ACL to write one. Pointing it at
 * a recoverer that cannot publish would retry its failures forever.
 */
@Configuration
public class OrderCancelledKafkaConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> orderCancelledContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${notification.order-cancelled.retry.interval-ms:1000}") long intervalMs,
            @Value("${notification.order-cancelled.retry.attempts:3}") long retries) {

        // Same settings Boot applies to its default factory (group id, auth-retry interval, ...),
        // plus this listener's own error handler.
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setCommonErrorHandler(dltErrorHandler(kafkaTemplate, intervalMs, retries));
        return factory;
    }

    /**
     * NOT a @Bean, on purpose. Boot applies any single CommonErrorHandler bean to its default
     * container factory - the one order-placed uses - which would send order-placed failures to a
     * nonexistent order-placed.DLT. Built here, it belongs to this factory alone.
     */
    static DefaultErrorHandler dltErrorHandler(KafkaTemplate<String, String> kafkaTemplate,
                                               long intervalMs, long retries) {
        DeadLetterPublishingRecoverer toDlt = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));

        DefaultErrorHandler handler = new DefaultErrorHandler(toDlt, new FixedBackOff(intervalMs, retries));
        handler.addNotRetryableExceptions(UnusableOrderCancelledException.class);
        return handler;
    }
}

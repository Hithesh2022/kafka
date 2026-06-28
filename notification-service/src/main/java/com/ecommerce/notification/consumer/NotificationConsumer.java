package com.ecommerce.notification.consumer;

import com.ecommerce.common.constants.KafkaTopics;
import com.fasterxml.jackson.databind.JsonNode;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * NotificationConsumer — final step in the Choreography Saga.
 *
 * Consumer group "notification-service" has completely independent offsets.
 * This means:
 *   - Restarting this service processes ONLY unprocessed notifications
 *   - A new analytics-service can be created with group "analytics-service"
 *     and it will independently receive ALL messages from the beginning
 *   - notification-service lag does NOT affect inventory or payment consumers
 *
 * Listens to orders.notification topic published by inventory-service.
 */
@Component
@Slf4j
public class NotificationConsumer {

    private final StringRedisTemplate redisTemplate;
    private static final String PREFIX = "notif:idempotency:";

    public NotificationConsumer(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @KafkaListener(
            topics = KafkaTopics.ORDERS_NOTIFICATION,
            groupId = "notification-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleNotification(ConsumerRecord<String, JsonNode> record, Acknowledgment ack) {
        JsonNode payload = record.value();
        String eventId   = payload.path("eventId").asText();
        String eventType = payload.path("eventType").asText();
        String orderId   = payload.path("orderId").asText();
        String customerId = payload.path("customerId").asText();

        // Idempotency — inline for lightweight notification service
        Boolean isNew = redisTemplate.opsForValue().setIfAbsent(PREFIX + eventId, "1", Duration.ofHours(24));
        if (Boolean.FALSE.equals(isNew)) {
            log.info("[notification-service] Duplicate notification eventId={}, skipping", eventId);
            ack.acknowledge();
            return;
        }

        try {
            switch (eventType) {
                case "INVENTORY_RESERVED" ->
                        log.info("[notification-service] EMAIL/SMS → Order CONFIRMED for customer={} orderId={}",
                                customerId, orderId);

                case "INVENTORY_FAILED" ->
                        log.info("[notification-service] EMAIL/SMS → Order CANCELLED (stock unavailable) for customer={} orderId={}",
                                customerId, orderId);

                case "PAYMENT_FAILED" ->
                        log.info("[notification-service] EMAIL/SMS → Payment FAILED for customer={} orderId={}",
                                customerId, orderId);

                case "ORDER_CANCELLED_REFUND_INITIATED" ->
                        log.info("[notification-service] EMAIL/SMS → Refund INITIATED for customer={} orderId={}",
                                customerId, orderId);

                default ->
                        log.warn("[notification-service] Unknown notification type: {}", eventType);
            }

            ack.acknowledge();
        } catch (Exception e) {
            log.error("[notification-service] Failed to send notification for orderId={}: {}", orderId, e.getMessage());
            // Best-effort: ACK anyway to avoid blocking the notification topic
            ack.acknowledge();
        }
    }
}

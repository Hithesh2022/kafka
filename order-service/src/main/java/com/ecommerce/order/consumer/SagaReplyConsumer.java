package com.ecommerce.order.consumer;

import com.ecommerce.common.constants.KafkaTopics;
import com.ecommerce.order.model.OrderStatus;
import com.ecommerce.order.service.OrderService;
import com.fasterxml.jackson.databind.JsonNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * SagaReplyConsumer — Order-Service's view into the distributed saga.
 *
 * This service does NOT orchestrate the saga — it only REACTS to replies
 * from PaymentService and InventoryService to keep the orders table in sync.
 *
 * Choreography: each service is autonomous.
 *   PaymentService   → publishes orders.payment.completed / orders.payment.failed
 *   InventoryService → publishes orders.inventory.reserved / orders.inventory.failed
 *   order-service    → listens here and updates order status
 *
 * No central coordinator — each service listens for what it cares about.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class SagaReplyConsumer {

    private final OrderService orderService;

    @KafkaListener(
            topics = {
                KafkaTopics.ORDERS_PAYMENT_COMPLETED,
                KafkaTopics.ORDERS_PAYMENT_FAILED,
                KafkaTopics.ORDERS_INVENTORY_RESERVED,
                KafkaTopics.ORDERS_INVENTORY_FAILED
            },
            groupId = "order-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onSagaReply(ConsumerRecord<String, JsonNode> record, Acknowledgment ack) {
        JsonNode payload = record.value();
        String eventType = payload.path("eventType").asText();
        String orderId   = payload.path("orderId").asText();

        log.info("[order-service] Saga reply: eventType={} orderId={}", eventType, orderId);

        try {
            OrderStatus newStatus = switch (eventType) {
                case "PAYMENT_COMPLETED"   -> OrderStatus.PAYMENT_COMPLETED;
                case "PAYMENT_FAILED"      -> OrderStatus.PAYMENT_FAILED;
                case "INVENTORY_RESERVED"  -> OrderStatus.COMPLETED;
                case "INVENTORY_FAILED"    -> OrderStatus.CANCELLED;
                default -> {
                    log.warn("[order-service] Unhandled saga reply type: {}", eventType);
                    yield null;
                }
            };

            if (newStatus != null) {
                orderService.updateStatus(UUID.fromString(orderId), newStatus);
            }

            ack.acknowledge();  // Manual commit — only after successful status update
        } catch (Exception e) {
            log.error("[order-service] Failed to process saga reply for order {}: {}", orderId, e.getMessage());
            ack.acknowledge();  // Spring error handler handles retry/DLQ routing
            throw e;
        }
    }
}

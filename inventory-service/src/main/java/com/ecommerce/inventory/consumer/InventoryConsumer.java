package com.ecommerce.inventory.consumer;

import com.ecommerce.common.constants.KafkaTopics;
import com.ecommerce.common.dto.InventoryEvent;
import com.ecommerce.common.dto.PaymentEvent;
import com.ecommerce.inventory.idempotency.IdempotencyGuard;
import com.ecommerce.inventory.service.InventoryWarehouseService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * InventoryConsumer — Choreography Saga step 2.
 *
 * Listens to orders.payment.completed (published by payment-service).
 * Completely independent of payment-service — it just reacts to events.
 *
 * Consumer group "inventory-service" tracks its own offsets independently.
 * Even if this service is down for an hour, it resumes exactly where it left off
 * without affecting payment-service or order-service.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryConsumer {

    private final InventoryWarehouseService warehouseService;
    private final IdempotencyGuard idempotencyGuard;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(
            topics = KafkaTopics.ORDERS_PAYMENT_COMPLETED,
            groupId = "inventory-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onPaymentCompleted(ConsumerRecord<String, PaymentEvent> record, Acknowledgment ack) {
        PaymentEvent event = record.value();
        log.info("[inventory-service] Processing PAYMENT_COMPLETED: orderId={}", event.getOrderId());

        if (idempotencyGuard.isDuplicate(event.getEventId())) {
            ack.acknowledge();
            return;
        }

        try {
            // productId/quantity must be fetched from the event or from a read model.
            // In this demo we embed it in the PaymentEvent's correlationId area.
            // In production: carry product info through the saga payload or query an order read-model.
            String productId = "PROD-" + event.getOrderId().substring(0, 4);
            int quantity = 2; // In production: stored in the saga state or event payload

            InventoryWarehouseService.InventoryResult result =
                    warehouseService.checkAndReserve(productId, quantity);

            if (result.success()) {
                InventoryEvent reserved = InventoryEvent.builder()
                        .eventId(UUID.randomUUID().toString())
                        .eventType("INVENTORY_RESERVED")
                        .orderId(event.getOrderId())
                        .customerId(event.getCustomerId())
                        .productId(productId)
                        .quantity(quantity)
                        .remainingStock(result.remainingStock())
                        .correlationId(event.getCorrelationId())
                        .occurredAt(LocalDateTime.now())
                        .build();

                kafkaTemplate.send(KafkaTopics.ORDERS_INVENTORY_RESERVED, event.getOrderId(), reserved);
                // Also notify customer
                kafkaTemplate.send(KafkaTopics.ORDERS_NOTIFICATION, event.getOrderId(), reserved);
                log.info("[inventory-service] INVENTORY_RESERVED for orderId={}", event.getOrderId());

            } else if (result.shouldRetry()) {
                throw new RuntimeException("Warehouse circuit open: " + result.failureReason());

            } else {
                // Insufficient stock → publish INVENTORY_FAILED → triggers compensation in order-service
                InventoryEvent failed = InventoryEvent.builder()
                        .eventId(UUID.randomUUID().toString())
                        .eventType("INVENTORY_FAILED")
                        .orderId(event.getOrderId())
                        .customerId(event.getCustomerId())
                        .productId(productId)
                        .quantity(quantity)
                        .failureReason(result.failureReason())
                        .correlationId(event.getCorrelationId())
                        .occurredAt(LocalDateTime.now())
                        .build();

                kafkaTemplate.send(KafkaTopics.ORDERS_INVENTORY_FAILED, event.getOrderId(), failed);
                kafkaTemplate.send(KafkaTopics.ORDERS_NOTIFICATION, event.getOrderId(), failed);
                log.warn("[inventory-service] INVENTORY_FAILED for orderId={}: {}",
                        event.getOrderId(), result.failureReason());
            }

            ack.acknowledge();

        } catch (Exception e) {
            log.error("[inventory-service] Error for orderId={}: {}", event.getOrderId(), e.getMessage());
            ack.acknowledge();
            throw e;
        }
    }
}

package com.ecommerce.payment.consumer;

import com.ecommerce.common.constants.KafkaTopics;
import com.ecommerce.common.dto.OrderEvent;
import com.ecommerce.common.dto.PaymentEvent;
import com.ecommerce.payment.idempotency.IdempotencyGuard;
import com.ecommerce.payment.service.PaymentGatewayService;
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
 * PaymentConsumer — autonomous microservice consumer.
 *
 * Listens to orders.created (Choreography Saga step 1).
 * Does NOT know about OrderService internals — only reacts to events.
 *
 * On success → publishes orders.payment.completed
 * On business failure → publishes orders.payment.failed
 * On circuit open / transient error → throws → Spring error handler retries/DLQs
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentConsumer {

    private final PaymentGatewayService paymentGatewayService;
    private final IdempotencyGuard idempotencyGuard;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(
            topics = KafkaTopics.ORDERS_CREATED,
            groupId = "payment-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onOrderCreated(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
        OrderEvent event = record.value();
        log.info("[payment-service] Processing ORDER_CREATED: orderId={} partition={} offset={}",
                event.getOrderId(), record.partition(), record.offset());

        // ── Idempotency check (Redis SETNX) ──────────────────────────────────
        if (idempotencyGuard.isDuplicate(event.getEventId())) {
            ack.acknowledge();
            return;
        }

        try {
            PaymentGatewayService.PaymentResult result =
                    paymentGatewayService.charge(event.getOrderId(), event.getTotalAmount());

            if (result.success()) {
                // ── Payment succeeded → publish PAYMENT_COMPLETED ──────────────
                PaymentEvent completed = PaymentEvent.builder()
                        .eventId(UUID.randomUUID().toString())
                        .eventType("PAYMENT_COMPLETED")
                        .orderId(event.getOrderId())
                        .customerId(event.getCustomerId())
                        .amount(event.getTotalAmount())
                        .transactionId(result.transactionId())
                        .correlationId(event.getCorrelationId())
                        .occurredAt(LocalDateTime.now())
                        .build();

                kafkaTemplate.send(KafkaTopics.ORDERS_PAYMENT_COMPLETED, event.getOrderId(), completed);
                log.info("[payment-service] PAYMENT_COMPLETED published for orderId={} txn={}",
                        event.getOrderId(), result.transactionId());

            } else if (result.shouldRetry()) {
                // ── Circuit open → re-throw so Spring retries with backoff ─────
                throw new RuntimeException("Payment circuit open: " + result.failureReason());

            } else {
                // ── Business failure (e.g. insufficient funds) → PAYMENT_FAILED ─
                PaymentEvent failed = PaymentEvent.builder()
                        .eventId(UUID.randomUUID().toString())
                        .eventType("PAYMENT_FAILED")
                        .orderId(event.getOrderId())
                        .customerId(event.getCustomerId())
                        .amount(event.getTotalAmount())
                        .failureReason(result.failureReason())
                        .correlationId(event.getCorrelationId())
                        .occurredAt(LocalDateTime.now())
                        .build();

                kafkaTemplate.send(KafkaTopics.ORDERS_PAYMENT_FAILED, event.getOrderId(), failed);
                log.warn("[payment-service] PAYMENT_FAILED published for orderId={}", event.getOrderId());
            }

            // ── Manual ACK — committed only after successful publish ──────────
            ack.acknowledge();

        } catch (Exception e) {
            log.error("[payment-service] Error processing payment for orderId={}: {}",
                    event.getOrderId(), e.getMessage());
            // Re-throw → Spring DefaultErrorHandler applies ExponentialBackOff → DLQ after max retries
            ack.acknowledge();
            throw e;
        }
    }
}

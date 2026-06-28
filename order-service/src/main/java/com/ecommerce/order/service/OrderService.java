package com.ecommerce.order.service;

import com.ecommerce.common.constants.KafkaTopics;
import com.ecommerce.common.dto.OrderEvent;
import com.ecommerce.order.dto.OrderRequest;
import com.ecommerce.order.model.Order;
import com.ecommerce.order.model.OrderStatus;
import com.ecommerce.order.outbox.OutboxService;
import com.ecommerce.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxService outboxService;

    /**
     * @Transactional covers BOTH the order insert AND the outbox insert.
     * If either fails → full rollback → no ghost events, no lost orders.
     * Kafka publish happens later via OutboxPoller — after this TX commits.
     */
    @Transactional
    public Order createOrder(OrderRequest request) {
        Order order = Order.builder()
                .customerId(request.getCustomerId())
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .totalAmount(request.getTotalAmount())
                .build();
        order = orderRepository.save(order);

        OrderEvent event = OrderEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType("ORDER_CREATED")
                .orderId(order.getId().toString())
                .customerId(order.getCustomerId())
                .productId(order.getProductId())
                .quantity(order.getQuantity())
                .totalAmount(order.getTotalAmount())
                .status(OrderStatus.PENDING.name())
                .correlationId(UUID.randomUUID().toString())
                .occurredAt(LocalDateTime.now())
                .retryCount(0)
                .build();

        outboxService.saveEvent(
                order.getId().toString(), "Order",
                "ORDER_CREATED", KafkaTopics.ORDERS_CREATED, event);

        log.info("[order-service] Order created: id={}", order.getId());
        return order;
    }

    @Transactional(readOnly = true)
    public Order getOrder(UUID id) {
        return orderRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("Order not found: " + id));
    }

    @Transactional
    public void updateStatus(UUID id, OrderStatus status) {
        orderRepository.updateStatus(id, status);
        log.info("[order-service] Order {} status → {}", id, status);
    }
}

package com.ecommerce.order.outbox;

import com.ecommerce.order.model.OutboxEvent;
import com.ecommerce.order.model.OutboxStatus;
import com.ecommerce.order.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Outbox Poller — the relay between the orders DB and Kafka.
 *
 * Runs in this service only. Payment/Inventory/Notification services
 * NEVER write to Kafka directly from a DB transaction — they use this pattern too
 * (but in their own service). For this demo, only order-service has an outbox table.
 *
 * FOR UPDATE SKIP LOCKED ensures that if multiple order-service pods are running,
 * they don't double-publish the same row.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxPoller {

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, Object> transactionalKafkaTemplate;

    @Value("${outbox.poller.batch-size:100}")
    private int batchSize;

    @Scheduled(fixedDelayString = "${outbox.poller.fixed-delay-ms:5000}")
    @Transactional
    public void pollAndPublish() {
        List<OutboxEvent> pending = outboxRepository.findPendingEvents(batchSize);
        if (pending.isEmpty()) return;

        log.info("OutboxPoller: publishing {} events", pending.size());

        transactionalKafkaTemplate.executeInTransaction(ops -> {
            for (OutboxEvent event : pending) {
                try {
                    ops.send(event.getTopic(), event.getAggregateId(), event.getPayload())
                            .whenComplete((result, ex) -> {
                                if (ex == null) {
                                    event.markPublished();
                                } else {
                                    event.markFailed(ex.getMessage());
                                    log.error("Failed to publish outbox event {}: {}", event.getId(), ex.getMessage());
                                }
                                outboxRepository.save(event);
                            });
                } catch (Exception e) {
                    event.markFailed(e.getMessage());
                    outboxRepository.save(event);
                }
            }
            return null;
        });
    }

    @Scheduled(fixedDelayString = "${outbox.poller.fixed-delay-ms:30000}")
    @Transactional
    public void requeueFailedEvents() {
        List<OutboxEvent> retryable = outboxRepository.findRetryableEvents(3, batchSize);
        retryable.forEach(e -> {
            e.setStatus(OutboxStatus.PENDING);
            outboxRepository.save(e);
        });
        if (!retryable.isEmpty()) {
            log.info("OutboxPoller: requeued {} failed events", retryable.size());
        }
    }
}

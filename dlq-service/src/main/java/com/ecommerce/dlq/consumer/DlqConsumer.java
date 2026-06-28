package com.ecommerce.dlq.consumer;

import com.ecommerce.common.constants.KafkaTopics;
import com.fasterxml.jackson.databind.JsonNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * DlqConsumer — dedicated microservice for dead letter queue management.
 *
 * Being a separate service means:
 *   - DLQ processing does not compete for resources with business consumers
 *   - Ops team can scale/restart DLQ service independently
 *   - Replay logic lives here — POST /api/dlq/replay re-publishes to original topic
 *   - Can integrate with PagerDuty, Slack, or JIRA for alerting
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class DlqConsumer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(
            topics = KafkaTopics.ORDERS_DLQ,
            groupId = "dlq-service",
            containerFactory = "dlqContainerFactory"
    )
    public void handleDlqMessage(ConsumerRecord<String, JsonNode> record, Acknowledgment ack) {
        String originalTopic = extractHeader(record, "x-original-topic");
        String retryCount    = extractHeader(record, "x-retry-count");
        String errorMessage  = extractHeader(record, "x-error-message");

        log.error("""
                ╔══════════════════════════════════════════════╗
                ║  [dlq-service] DEAD LETTER QUEUE MESSAGE     ║
                ╠══════════════════════════════════════════════╣
                ║  Key            : {}
                ║  Original Topic : {}
                ║  DLQ Partition  : {}
                ║  DLQ Offset     : {}
                ║  Retry Count    : {}
                ║  Error          : {}
                ║  Payload        : {}
                ╚══════════════════════════════════════════════╝
                """,
                record.key(), originalTopic, record.partition(),
                record.offset(), retryCount, errorMessage, record.value());

        // In production:
        // 1. Persist to dead_messages table (for audit + dashboard)
        // 2. Send alert to PagerDuty / Slack
        // 3. Expose GET /api/dlq and POST /api/dlq/{id}/replay endpoints
        //    where replay re-publishes to the original topic after ops inspection

        ack.acknowledge(); // Always ACK from DLQ — recorded, don't redeliver
    }

    /**
     * Replay a DLQ message back to its original topic.
     * Called by the replay REST endpoint after the root cause is fixed.
     */
    public void replay(String originalTopic, String key, Object payload) {
        log.info("[dlq-service] Replaying message to topic={} key={}", originalTopic, key);
        kafkaTemplate.send(originalTopic, key, payload);
    }

    private String extractHeader(ConsumerRecord<?, ?> record, String name) {
        var h = record.headers().lastHeader(name);
        return h != null ? new String(h.value(), StandardCharsets.UTF_8) : "unknown";
    }
}

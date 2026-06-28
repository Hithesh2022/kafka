package com.ecommerce.order.repository;

import com.ecommerce.order.model.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxRepository extends JpaRepository<OutboxEvent, UUID> {

    @Query(value = "SELECT * FROM outbox_events WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT :batchSize FOR UPDATE SKIP LOCKED",
           nativeQuery = true)
    List<OutboxEvent> findPendingEvents(int batchSize);

    @Query(value = "SELECT * FROM outbox_events WHERE status = 'FAILED' AND retry_count < :maxRetries ORDER BY created_at ASC LIMIT :batchSize",
           nativeQuery = true)
    List<OutboxEvent> findRetryableEvents(int maxRetries, int batchSize);
}

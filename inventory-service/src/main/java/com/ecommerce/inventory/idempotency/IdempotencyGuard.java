package com.ecommerce.inventory.idempotency;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
@RequiredArgsConstructor
@Slf4j
public class IdempotencyGuard {

    private final StringRedisTemplate redisTemplate;
    private static final String PREFIX = "inventory:idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    public boolean isDuplicate(String eventId) {
        Boolean isNew = redisTemplate.opsForValue().setIfAbsent(PREFIX + eventId, "1", TTL);
        if (Boolean.FALSE.equals(isNew)) {
            log.warn("[inventory-service] Duplicate eventId={} — skipping", eventId);
            return true;
        }
        return false;
    }
}

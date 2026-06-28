package com.ecommerce.payment.idempotency;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Redis-based idempotency guard.
 * Each service has its own instance with its own namespace prefix.
 * payment-service uses "payment:idempotency:" prefix — independent of other services.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class IdempotencyGuard {

    private final StringRedisTemplate redisTemplate;
    private static final String PREFIX = "payment:idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    /**
     * Atomically checks-and-sets via Redis SETNX.
     * Returns true if this eventId was already seen (duplicate — skip).
     * Returns false if this is the first time (process it).
     */
    public boolean isDuplicate(String eventId) {
        Boolean isNew = redisTemplate.opsForValue().setIfAbsent(PREFIX + eventId, "1", TTL);
        if (Boolean.FALSE.equals(isNew)) {
            log.warn("[payment-service] Duplicate eventId={} — skipping", eventId);
            return true;
        }
        return false;
    }
}

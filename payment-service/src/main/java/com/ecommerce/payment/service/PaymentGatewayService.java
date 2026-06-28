package com.ecommerce.payment.service;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;

/**
 * PaymentGatewayService — wraps the external payment gateway call with a Circuit Breaker.
 *
 * Circuit Breaker states:
 *   CLOSED   → normal calls, failures tracked
 *   OPEN     → fast-fail, calls to gateway skipped, fallback returned immediately
 *   HALF-OPEN → limited calls allowed to probe recovery
 *
 * When OPEN, the consumer gets shouldRetry=true → routes to orders.retry topic
 * instead of immediately routing to DLQ. This preserves the message for later processing.
 */
@Service
@Slf4j
public class PaymentGatewayService {

    @CircuitBreaker(name = "paymentGateway", fallbackMethod = "gatewayFallback")
    public PaymentResult charge(String orderId, BigDecimal amount) {
        log.info("[payment-service] Charging gateway: orderId={} amount={}", orderId, amount);

        // Simulate 20% failure rate to trigger circuit breaker in demo
        if (Math.random() < 0.2) {
            throw new RuntimeException("Payment gateway timeout");
        }

        String txnId = "TXN-" + orderId.substring(0, Math.min(8, orderId.length())).toUpperCase();
        log.info("[payment-service] Gateway success: txnId={}", txnId);
        return PaymentResult.success(txnId);
    }

    public PaymentResult gatewayFallback(String orderId, BigDecimal amount, Exception ex) {
        log.warn("[payment-service] Circuit OPEN for orderId={} — fallback: {}", orderId, ex.getMessage());
        return PaymentResult.circuitOpen("Gateway unavailable: " + ex.getMessage());
    }

    public record PaymentResult(boolean success, boolean shouldRetry,
                                String transactionId, String failureReason) {
        static PaymentResult success(String txnId) {
            return new PaymentResult(true, false, txnId, null);
        }
        static PaymentResult circuitOpen(String reason) {
            return new PaymentResult(false, true, null, reason);
        }
        static PaymentResult businessFailure(String reason) {
            return new PaymentResult(false, false, null, reason);
        }
    }
}

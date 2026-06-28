package com.ecommerce.inventory.service;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * InventoryWarehouseService — wraps warehouse system calls with a Circuit Breaker.
 * Completely independent of PaymentService's circuit breaker instance and state.
 */
@Service
@Slf4j
public class InventoryWarehouseService {

    @CircuitBreaker(name = "inventoryWarehouse", fallbackMethod = "warehouseFallback")
    public InventoryResult checkAndReserve(String productId, int quantity) {
        log.info("[inventory-service] Checking stock: productId={} qty={}", productId, quantity);

        // Simulate warehouse call — 70% chance of sufficient stock
        int stock = (int) (Math.random() * 100) + 1;
        if (stock >= quantity) {
            log.info("[inventory-service] Stock reserved: productId={} stock={} remaining={}",
                    productId, stock, stock - quantity);
            return InventoryResult.success(stock - quantity);
        } else {
            log.warn("[inventory-service] Insufficient stock: productId={} available={} needed={}",
                    productId, stock, quantity);
            return InventoryResult.insufficientStock(stock, quantity);
        }
    }

    public InventoryResult warehouseFallback(String productId, int quantity, Exception ex) {
        log.warn("[inventory-service] Circuit OPEN for productId={}: {}", productId, ex.getMessage());
        return InventoryResult.circuitOpen("Warehouse unavailable: " + ex.getMessage());
    }

    public record InventoryResult(boolean success, boolean shouldRetry,
                                  int remainingStock, String failureReason) {
        static InventoryResult success(int remaining) {
            return new InventoryResult(true, false, remaining, null);
        }
        static InventoryResult insufficientStock(int available, int needed) {
            return new InventoryResult(false, false, available,
                    "Insufficient stock: available=" + available + " needed=" + needed);
        }
        static InventoryResult circuitOpen(String reason) {
            return new InventoryResult(false, true, 0, reason);
        }
    }
}

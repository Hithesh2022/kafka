package com.ecommerce.common.constants;

/**
 * Single source of truth for all Kafka topic names.
 * All microservices import this — changing a topic name here changes it everywhere.
 */
public final class KafkaTopics {

    private KafkaTopics() {}

    // ── Order lifecycle ───────────────────────────────────────────────────────
    public static final String ORDERS_CREATED              = "orders.created";

    // ── Payment saga ──────────────────────────────────────────────────────────
    public static final String ORDERS_PAYMENT_COMPLETED    = "orders.payment.completed";
    public static final String ORDERS_PAYMENT_FAILED       = "orders.payment.failed";

    // ── Inventory saga ────────────────────────────────────────────────────────
    public static final String ORDERS_INVENTORY_RESERVED   = "orders.inventory.reserved";
    public static final String ORDERS_INVENTORY_FAILED     = "orders.inventory.failed";

    // ── Notifications ─────────────────────────────────────────────────────────
    public static final String ORDERS_NOTIFICATION         = "orders.notification";

    // ── Reliability ───────────────────────────────────────────────────────────
    public static final String ORDERS_RETRY                = "orders.retry";
    public static final String ORDERS_DLQ                  = "orders.dlq";
}

CREATE TABLE dead_messages (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    original_topic VARCHAR(255)  NOT NULL,
    message_key    VARCHAR(255),
    payload        JSONB,
    retry_count    INTEGER       NOT NULL DEFAULT 0,
    error_message  TEXT,
    received_at    TIMESTAMP     NOT NULL DEFAULT NOW(),
    replayed_at    TIMESTAMP,
    replayed_to    VARCHAR(255)
);

CREATE INDEX idx_dead_messages_topic ON dead_messages(original_topic);
CREATE INDEX idx_dead_messages_received ON dead_messages(received_at DESC);

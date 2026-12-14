package io.pulseledger.ingestion.model;

/**
 * Backpressure strategies when the bounded ingestion ring buffer reaches capacity.
 */
public enum OverflowPolicy {
    REJECT_429,
    DROP_OLDEST,
    BLOCK_WITH_TIMEOUT
}

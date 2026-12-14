package io.pulseledger.ingestion.model;

/**
 * Supported lakehouse file formats for flushed event batches.
 */
public enum StorageFormat {
    NDJSON,
    PARQUET
}

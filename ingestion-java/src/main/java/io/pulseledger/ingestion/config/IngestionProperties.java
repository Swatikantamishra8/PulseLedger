package io.pulseledger.ingestion.config;

import io.pulseledger.ingestion.model.OverflowPolicy;
import io.pulseledger.ingestion.model.StorageFormat;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Externalized configuration for bounded buffering, payload guardrails, lakehouse format, and DLQ spillover.
 */
@Validated
@ConfigurationProperties(prefix = "pulseledger.ingestion")
public record IngestionProperties(
        @NotBlank String lakeDir,
        @Min(1) int bufferCapacity,
        @Min(1) int batchSize,
        @Min(50) long flushIntervalMs,
        StorageFormat storageFormat,
        OverflowPolicy overflowPolicy,
        @Min(1) long offerTimeoutMs,
        String deadLetterDir,
        @Min(1) int maxSourceLength,
        @Min(1) int maxEventTypeLength,
        @Min(0) int maxAttributesCount,
        @Min(1) int maxAttributeKeyLength,
        @Min(0) int maxAttributeValueLength
) {
    public IngestionProperties {
        if (storageFormat == null) {
            storageFormat = StorageFormat.NDJSON;
        }
        if (overflowPolicy == null) {
            overflowPolicy = OverflowPolicy.REJECT_429;
        }
        if (offerTimeoutMs <= 0) {
            offerTimeoutMs = 50L;
        }
        if (deadLetterDir == null || deadLetterDir.isBlank()) {
            deadLetterDir = lakeDir + "/_dead_letter";
        }
        if (maxSourceLength <= 0) {
            maxSourceLength = 128;
        }
        if (maxEventTypeLength <= 0) {
            maxEventTypeLength = 128;
        }
        if (maxAttributesCount <= 0) {
            maxAttributesCount = 32;
        }
        if (maxAttributeKeyLength <= 0) {
            maxAttributeKeyLength = 64;
        }
        if (maxAttributeValueLength <= 0) {
            maxAttributeValueLength = 512;
        }
    }
}

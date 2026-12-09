package io.pulseledger.ingestion.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Externalized configuration for the bounded ring buffer and partitioned lakehouse writer.
 */
@Validated
@ConfigurationProperties(prefix = "pulseledger.ingestion")
public record IngestionProperties(
        @NotBlank String lakeDir,
        @Min(1) int bufferCapacity,
        @Min(1) int batchSize,
        @Min(50) long flushIntervalMs
) {
}

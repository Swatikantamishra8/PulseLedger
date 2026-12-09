package io.pulseledger.ingestion.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Service health payload exposed at GET /health.
 */
public record HealthResponse(
        String status,
        @JsonProperty("java_version") String javaVersion,
        @JsonProperty("virtual_threads_enabled") boolean virtualThreadsEnabled,
        @JsonProperty("lake_dir") String lakeDir,
        @JsonProperty("buffer_depth") int bufferDepth,
        @JsonProperty("buffer_capacity") int bufferCapacity
) {
}

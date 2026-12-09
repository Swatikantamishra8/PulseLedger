package io.pulseledger.ingestion.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

/**
 * Live throughput and buffer telemetry exposed at GET /metrics.
 */
public record MetricsResponse(
        @JsonProperty("total_ingested") long totalIngested,
        @JsonProperty("total_flushed") long totalFlushed,
        @JsonProperty("total_rejected") long totalRejected,
        @JsonProperty("total_batches_flushed") long totalBatchesFlushed,
        @JsonProperty("buffer_depth") int bufferDepth,
        @JsonProperty("buffer_capacity") int bufferCapacity,
        @JsonProperty("ingestion_rate_per_sec") double ingestionRatePerSec,
        @JsonProperty("uptime_seconds") double uptimeSeconds,
        @JsonProperty("last_flush_timestamp") Instant lastFlushTimestamp
) {
}

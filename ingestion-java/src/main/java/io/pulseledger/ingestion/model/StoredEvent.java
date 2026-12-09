package io.pulseledger.ingestion.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.Map;

/**
 * Canonical normalized event record persisted as NDJSON lines inside data/lake/dt=YYYY-MM-DD/.
 */
public record StoredEvent(
        @JsonProperty("event_id") String eventId,
        String source,
        @JsonProperty("event_type") String eventType,
        double value,
        Instant timestamp,
        @JsonProperty("ingested_at") Instant ingestedAt,
        Map<String, Object> attributes
) {
}

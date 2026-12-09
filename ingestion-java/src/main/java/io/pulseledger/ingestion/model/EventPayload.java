package io.pulseledger.ingestion.model;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

/**
 * Inbound operational/telemetry event payload accepted by POST /api/v1/events.
 */
public record EventPayload(
        @JsonProperty("event_id") @JsonAlias("eventId") String eventId,
        @NotBlank(message = "source must not be blank") String source,
        @NotBlank(message = "event_type must not be blank") @JsonProperty("event_type") @JsonAlias("eventType") String eventType,
        @NotNull(message = "value must not be null") Double value,
        Instant timestamp,
        Map<String, Object> attributes
) {
    /**
     * Normalizes optional fields (event_id, timestamp, attributes) into an immutable lakehouse record.
     */
    public StoredEvent toStoredEvent(Instant ingestedAt) {
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException("value must be finite");
        }
        String resolvedId = (eventId == null || eventId.isBlank()) ? UUID.randomUUID().toString() : eventId;
        Instant resolvedTimestamp = (timestamp == null) ? ingestedAt : timestamp;
        Map<String, Object> resolvedAttributes = (attributes == null)
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(attributes);
        return new StoredEvent(
                resolvedId,
                source,
                eventType,
                value,
                resolvedTimestamp,
                ingestedAt,
                resolvedAttributes
        );
    }
}

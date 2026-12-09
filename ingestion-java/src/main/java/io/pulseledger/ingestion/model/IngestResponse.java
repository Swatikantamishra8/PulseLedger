package io.pulseledger.ingestion.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Response returned when an event is accepted into the bounded ingestion ring buffer.
 */
public record IngestResponse(
        String status,
        @JsonProperty("event_id") String eventId,
        String partition,
        @JsonProperty("buffer_depth") int bufferDepth
) {
}

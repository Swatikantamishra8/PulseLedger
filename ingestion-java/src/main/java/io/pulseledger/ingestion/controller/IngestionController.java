package io.pulseledger.ingestion.controller;

import io.pulseledger.ingestion.model.EventPayload;
import io.pulseledger.ingestion.model.HealthResponse;
import io.pulseledger.ingestion.model.IngestResponse;
import io.pulseledger.ingestion.model.MetricsResponse;
import io.pulseledger.ingestion.service.IngestionService;
import jakarta.validation.Valid;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST endpoints for high-concurrency event ingestion, service health, and live buffer telemetry.
 */
@RestController
public class IngestionController {

    private final IngestionService ingestionService;

    public IngestionController(IngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    @PostMapping("/api/v1/events")
    public ResponseEntity<IngestResponse> ingestEvent(@Valid @RequestBody EventPayload payload) {
        IngestResponse response = ingestionService.ingest(payload);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    @GetMapping("/health")
    public HealthResponse health() {
        return ingestionService.health();
    }

    @GetMapping("/metrics")
    public MetricsResponse metrics() {
        return ingestionService.metrics();
    }

    @ExceptionHandler(IngestionService.BufferOverflowException.class)
    public ResponseEntity<Map<String, Object>> handleOverflow(IngestionService.BufferOverflowException ex) {
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .body(Map.of("error", "BUFFER_OVERFLOW", "message", ex.getMessage()));
    }

    @ExceptionHandler({IllegalArgumentException.class, MethodArgumentNotValidException.class})
    public ResponseEntity<Map<String, Object>> handleBadRequest(Exception ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(Map.of("error", "INVALID_EVENT", "message", ex.getMessage()));
    }
}

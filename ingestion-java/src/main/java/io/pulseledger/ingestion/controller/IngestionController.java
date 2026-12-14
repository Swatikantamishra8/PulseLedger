package io.pulseledger.ingestion.controller;

import io.pulseledger.ingestion.model.EventPayload;
import io.pulseledger.ingestion.model.HealthResponse;
import io.pulseledger.ingestion.model.IngestResponse;
import io.pulseledger.ingestion.model.MetricsResponse;
import io.pulseledger.ingestion.service.IngestionService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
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
    public ProblemDetail handleOverflow(IngestionService.BufferOverflowException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.TOO_MANY_REQUESTS, ex.getMessage());
        problem.setType(URI.create("https://pulseledger.io/errors/buffer-overflow"));
        problem.setTitle("Ingestion Buffer Saturated");
        problem.setProperty("error_code", "BUFFER_OVERFLOW");
        return problem;
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ProblemDetail handleValidationError(MethodArgumentNotValidException ex) {
        String detail = ex.getBindingResult().getFieldErrors().stream()
                .map(err -> err.getField() + ": " + err.getDefaultMessage())
                .collect(Collectors.joining("; "));
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, detail);
        problem.setType(URI.create("https://pulseledger.io/errors/invalid-event"));
        problem.setTitle("Event Payload Validation Failed");
        problem.setProperty("error_code", "INVALID_EVENT");
        return problem;
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ProblemDetail handleIllegalArgument(IllegalArgumentException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
        problem.setType(URI.create("https://pulseledger.io/errors/invalid-event"));
        problem.setTitle("Event Payload Guardrail Violated");
        problem.setProperty("error_code", "INVALID_EVENT");
        return problem;
    }
}

package io.pulseledger.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulseledger.ingestion.model.EventPayload;
import io.pulseledger.ingestion.model.HealthResponse;
import io.pulseledger.ingestion.model.IngestResponse;
import io.pulseledger.ingestion.model.MetricsResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class IngestionControllerTest {

    @TempDir
    static Path tempLakeDir;

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("pulseledger.ingestion.lake-dir", () -> tempLakeDir.toString());
        registry.add("pulseledger.ingestion.buffer-capacity", () -> 100);
        registry.add("pulseledger.ingestion.batch-size", () -> 5);
        registry.add("pulseledger.ingestion.flush-interval-ms", () -> 150);
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void healthAndMetricsAndEventFlushEndToEnd() throws Exception {
        ResponseEntity<HealthResponse> healthResp = restTemplate.getForEntity("/health", HealthResponse.class);
        assertThat(healthResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(healthResp.getBody()).isNotNull();
        assertThat(healthResp.getBody().status()).isEqualTo("UP");
        assertThat(healthResp.getBody().virtualThreadsEnabled()).isTrue();

        EventPayload payload = new EventPayload(
                "evt-test-1",
                "payments-api",
                "latency_ms",
                88.5,
                Instant.parse("2026-12-09T02:15:00Z"),
                Map.of("env", "test")
        );

        ResponseEntity<IngestResponse> ingestResp = restTemplate.postForEntity(
                "/api/v1/events",
                payload,
                IngestResponse.class
        );
        assertThat(ingestResp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(ingestResp.getBody()).isNotNull();
        assertThat(ingestResp.getBody().eventId()).isEqualTo("evt-test-1");
        assertThat(ingestResp.getBody().partition()).isEqualTo("dt=2026-12-09");

        // Wait briefly for virtual-thread periodic flusher (150ms interval)
        Thread.sleep(450);

        ResponseEntity<MetricsResponse> metricsResp = restTemplate.getForEntity("/metrics", MetricsResponse.class);
        assertThat(metricsResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(metricsResp.getBody()).isNotNull();
        assertThat(metricsResp.getBody().totalIngested()).isGreaterThanOrEqualTo(1);
        assertThat(metricsResp.getBody().totalFlushed()).isGreaterThanOrEqualTo(1);

        Path partitionDir = tempLakeDir.resolve("dt=2026-12-09");
        assertThat(partitionDir).isDirectory();
        try (var stream = Files.list(partitionDir)) {
            List<Path> jsonFiles = stream.filter(p -> p.toString().endsWith(".json")).toList();
            assertThat(jsonFiles).isNotEmpty();
        }
    }

    @Test
    void invalidPayloadReturnsBadRequest() {
        EventPayload badPayload = new EventPayload(
                "evt-bad",
                "",
                "latency_ms",
                12.0,
                Instant.now(),
                Map.of()
        );
        ResponseEntity<String> resp = restTemplate.postForEntity("/api/v1/events", badPayload, String.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}

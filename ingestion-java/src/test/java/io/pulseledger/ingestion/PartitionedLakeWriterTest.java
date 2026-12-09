package io.pulseledger.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.pulseledger.ingestion.buffer.PartitionedLakeWriter;
import io.pulseledger.ingestion.model.StoredEvent;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartitionedLakeWriterTest {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = JsonMapper.builder()
            .findAndAddModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    @Test
    void writesHivePartitionedNdjsonFilesWithoutTempLeftovers() throws Exception {
        PartitionedLakeWriter writer = new PartitionedLakeWriter(tempDir, objectMapper);

        Instant day1 = Instant.parse("2026-12-08T23:50:00Z");
        Instant day2 = Instant.parse("2026-12-09T00:05:00Z");

        List<StoredEvent> events = List.of(
                new StoredEvent("e-1", "auth-svc", "latency_ms", 18.4, day1, day1, Map.of("region", "us-east")),
                new StoredEvent("e-2", "checkout-api", "latency_ms", 240.0, day2, day2, Map.of("region", "ap-south")),
                new StoredEvent("e-3", "checkout-api", "latency_ms", 25.1, day2, day2, Map.of())
        );

        List<Path> written = writer.writeBatch(events);
        assertThat(written).hasSize(2);
        assertThat(tempDir.resolve("dt=2026-12-08")).isDirectory();
        assertThat(tempDir.resolve("dt=2026-12-09")).isDirectory();

        Path day2File = written.stream()
                .filter(p -> p.toString().contains("dt=2026-12-09"))
                .findFirst()
                .orElseThrow();
        List<String> lines = Files.readAllLines(day2File);
        assertThat(lines).hasSize(2);

        JsonNode parsed = objectMapper.readTree(lines.get(0));
        assertThat(parsed.get("event_id").asText()).isEqualTo("e-2");
        assertThat(parsed.get("event_type").asText()).isEqualTo("latency_ms");
        assertThat(parsed.get("value").asDouble()).isEqualTo(240.0);

        // Confirm no .tmp files remain
        try (var stream = Files.walk(tempDir)) {
            assertThat(stream.filter(p -> p.getFileName().toString().endsWith(".tmp")).toList()).isEmpty();
        }
    }
}

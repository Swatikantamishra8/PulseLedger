package io.pulseledger.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.pulseledger.ingestion.buffer.DeadLetterWriter;
import io.pulseledger.ingestion.buffer.LakeWriter;
import io.pulseledger.ingestion.config.IngestionProperties;
import io.pulseledger.ingestion.model.EventPayload;
import io.pulseledger.ingestion.model.OverflowPolicy;
import io.pulseledger.ingestion.model.StorageFormat;
import io.pulseledger.ingestion.service.IngestionService;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DeadLetterSpilloverTest {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = JsonMapper.builder()
            .findAndAddModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    @Test
    void failedFlushSpillsBatchToDeadLetterDirectoryAndUpdatesMetrics() throws Exception {
        Path dlqDir = tempDir.resolve("_dead_letter");
        IngestionProperties props = new IngestionProperties(
                tempDir.toString(), 50, 10, 1000,
                StorageFormat.NDJSON, OverflowPolicy.REJECT_429, 50, dlqDir.toString(),
                128, 128, 32, 64, 512
        );
        LakeWriter failingWriter = events -> {
            throw new IOException("simulated disk failure");
        };
        DeadLetterWriter dlqWriter = new DeadLetterWriter(dlqDir, objectMapper);

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            IngestionService service = new IngestionService(
                    props, executor, failingWriter, dlqWriter, new SimpleMeterRegistry(), true
            );

            service.ingest(new EventPayload("dlq-1", "checkout", "latency_ms", 42.0, Instant.now(), Map.of()));
            service.ingest(new EventPayload("dlq-2", "checkout", "latency_ms", 43.0, Instant.now(), Map.of()));

            int flushed = service.flushOnce();
            assertThat(flushed).isZero();
            assertThat(service.metrics().totalDeadLettered()).isEqualTo(2);
            assertThat(service.metrics().totalFlushed()).isZero();

            try (var files = Files.list(dlqDir)) {
                List<Path> dlqFiles = files.filter(p -> p.getFileName().toString().endsWith(".json")).toList();
                assertThat(dlqFiles).hasSize(1);
                assertThat(Files.readAllLines(dlqFiles.get(0))).hasSize(2);
            }
        }
    }
}

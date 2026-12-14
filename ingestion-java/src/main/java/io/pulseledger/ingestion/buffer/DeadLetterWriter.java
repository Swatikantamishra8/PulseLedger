package io.pulseledger.ingestion.buffer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pulseledger.ingestion.model.StoredEvent;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Writes failed lakehouse flush batches to a local dead-letter NDJSON directory for later replay.
 */
public class DeadLetterWriter {

    private final Path deadLetterDir;
    private final ObjectMapper objectMapper;
    private final AtomicLong sequence = new AtomicLong(0);

    public DeadLetterWriter(Path deadLetterDir, ObjectMapper objectMapper) {
        this.deadLetterDir = deadLetterDir;
        this.objectMapper = objectMapper;
    }

    public Path writeDeadLetters(List<StoredEvent> events) throws IOException {
        if (events == null || events.isEmpty()) {
            return null;
        }
        Files.createDirectories(deadLetterDir);
        long seq = sequence.incrementAndGet();
        String baseName = "dlq-" + System.currentTimeMillis() + "-" + seq;
        Path tempFile = deadLetterDir.resolve("." + baseName + ".tmp");
        Path targetFile = deadLetterDir.resolve(baseName + ".json");

        try (BufferedWriter writer = Files.newBufferedWriter(tempFile, StandardCharsets.UTF_8)) {
            for (StoredEvent event : events) {
                writer.write(objectMapper.writeValueAsString(event));
                writer.newLine();
            }
        }
        PartitionedLakeWriter.atomicMove(tempFile, targetFile);
        return targetFile;
    }
}

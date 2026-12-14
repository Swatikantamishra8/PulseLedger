package io.pulseledger.ingestion.buffer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pulseledger.ingestion.model.StoredEvent;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Atomically persists event batches as Hive-partitioned NDJSON files under data/lake/dt=YYYY-MM-DD/.
 */
public class PartitionedLakeWriter implements LakeWriter {

    private final Path lakeDir;
    private final ObjectMapper objectMapper;
    private final AtomicLong fileSequence = new AtomicLong(0);

    public PartitionedLakeWriter(Path lakeDir, ObjectMapper objectMapper) {
        this.lakeDir = lakeDir;
        this.objectMapper = objectMapper;
    }

    /**
     * Computes Hive partition directory name (dt=YYYY-MM-DD) for a UTC instant.
     */
    public static String partitionName(Instant timestamp) {
        LocalDate date = timestamp.atZone(ZoneOffset.UTC).toLocalDate();
        return "dt=" + date;
    }

    /**
     * Groups events by UTC date partition in insertion order.
     */
    public static Map<String, List<StoredEvent>> groupByPartition(List<StoredEvent> events) {
        Map<String, List<StoredEvent>> byPartition = new LinkedHashMap<>();
        for (StoredEvent event : events) {
            String partition = partitionName(event.timestamp());
            byPartition.computeIfAbsent(partition, ignored -> new ArrayList<>()).add(event);
        }
        return byPartition;
    }

    @Override
    public List<Path> writeBatch(List<StoredEvent> events) throws IOException {
        if (events == null || events.isEmpty()) {
            return List.of();
        }
        Files.createDirectories(lakeDir);

        Map<String, List<StoredEvent>> byPartition = groupByPartition(events);
        List<Path> writtenFiles = new ArrayList<>(byPartition.size());
        long epochMillis = System.currentTimeMillis();

        for (Map.Entry<String, List<StoredEvent>> entry : byPartition.entrySet()) {
            Path partitionDir = lakeDir.resolve(entry.getKey());
            Files.createDirectories(partitionDir);

            long seq = fileSequence.incrementAndGet();
            String baseName = "events-" + epochMillis + "-" + seq;
            Path tempFile = partitionDir.resolve("." + baseName + ".tmp");
            Path targetFile = partitionDir.resolve(baseName + ".json");

            try (BufferedWriter writer = Files.newBufferedWriter(tempFile, StandardCharsets.UTF_8)) {
                for (StoredEvent event : entry.getValue()) {
                    writer.write(objectMapper.writeValueAsString(event));
                    writer.newLine();
                }
            }

            atomicMove(tempFile, targetFile);
            writtenFiles.add(targetFile);
        }

        return writtenFiles;
    }

    static void atomicMove(Path tempFile, Path targetFile) throws IOException {
        try {
            Files.move(tempFile, targetFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException ex) {
            Files.move(tempFile, targetFile, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}

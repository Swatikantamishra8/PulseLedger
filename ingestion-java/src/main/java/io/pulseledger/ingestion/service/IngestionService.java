package io.pulseledger.ingestion.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pulseledger.ingestion.buffer.BoundedRingBuffer;
import io.pulseledger.ingestion.buffer.PartitionedLakeWriter;
import io.pulseledger.ingestion.config.IngestionProperties;
import io.pulseledger.ingestion.model.EventPayload;
import io.pulseledger.ingestion.model.HealthResponse;
import io.pulseledger.ingestion.model.IngestResponse;
import io.pulseledger.ingestion.model.MetricsResponse;
import io.pulseledger.ingestion.model.StoredEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Coordinates virtual-thread HTTP event buffering and periodic/batch-triggered lakehouse flushes.
 */
@Service
public class IngestionService {

    private static final Logger log = LoggerFactory.getLogger(IngestionService.class);

    private final IngestionProperties properties;
    private final ExecutorService virtualThreadExecutor;
    private final BoundedRingBuffer<StoredEvent> ringBuffer;
    private final PartitionedLakeWriter lakeWriter;
    private final boolean virtualThreadsEnabled;

    private final Instant startedAt = Instant.now();
    private final AtomicLong totalIngested = new AtomicLong(0);
    private final AtomicLong totalFlushed = new AtomicLong(0);
    private final AtomicLong totalRejected = new AtomicLong(0);
    private final AtomicLong totalBatchesFlushed = new AtomicLong(0);
    private final AtomicReference<Instant> lastFlushTimestamp = new AtomicReference<>();

    private Future<?> flusherTask;

    public IngestionService(
            IngestionProperties properties,
            ExecutorService virtualThreadExecutor,
            ObjectMapper objectMapper,
            @Value("${spring.threads.virtual.enabled:true}") boolean virtualThreadsEnabled
    ) {
        this.properties = properties;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.virtualThreadsEnabled = virtualThreadsEnabled;
        this.ringBuffer = new BoundedRingBuffer<>(properties.bufferCapacity(), properties.batchSize());
        this.lakeWriter = new PartitionedLakeWriter(Path.of(properties.lakeDir()).toAbsolutePath().normalize(), objectMapper);
    }

    @PostConstruct
    public void startFlusher() {
        this.flusherTask = virtualThreadExecutor.submit(this::runFlushLoop);
        log.info(
                "PulseLedger flusher started on virtual thread (lakeDir={}, capacity={}, batchSize={}, flushIntervalMs={})",
                properties.lakeDir(), properties.bufferCapacity(), properties.batchSize(), properties.flushIntervalMs()
        );
    }

    @PreDestroy
    public void stopAndDrain() {
        ringBuffer.close();
        if (flusherTask != null) {
            try {
                flusherTask.get(5, TimeUnit.SECONDS);
            } catch (Exception ex) {
                log.warn("Flusher shutdown wait interrupted: {}", ex.getMessage());
            }
        }
        flushRemaining();
    }

    /**
     * Validates and buffers an event; throws BufferOverflowException if the bounded ring is saturated.
     */
    public IngestResponse ingest(EventPayload payload) {
        Instant now = Instant.now();
        StoredEvent storedEvent = payload.toStoredEvent(now);

        if (!ringBuffer.offer(storedEvent)) {
            totalRejected.incrementAndGet();
            throw new BufferOverflowException("Ingestion buffer is full (capacity=" + ringBuffer.capacity() + ")");
        }

        totalIngested.incrementAndGet();
        String partition = PartitionedLakeWriter.partitionName(storedEvent.timestamp());
        return new IngestResponse("ACCEPTED", storedEvent.eventId(), partition, ringBuffer.size());
    }

    /**
     * Synchronously drains and flushes up to one batch immediately (useful for deterministic tests and shutdown).
     */
    public int flushOnce() {
        List<StoredEvent> batch = ringBuffer.drainUpTo(properties.batchSize());
        return persistBatch(batch);
    }

    public HealthResponse health() {
        return new HealthResponse(
                "UP",
                Runtime.version().toString(),
                virtualThreadsEnabled,
                Path.of(properties.lakeDir()).toAbsolutePath().normalize().toString(),
                ringBuffer.size(),
                ringBuffer.capacity()
        );
    }

    public MetricsResponse metrics() {
        long ingested = totalIngested.get();
        double uptimeSeconds = Math.max(0.001, (Instant.now().toEpochMilli() - startedAt.toEpochMilli()) / 1000.0);
        double rate = ingested / uptimeSeconds;
        return new MetricsResponse(
                ingested,
                totalFlushed.get(),
                totalRejected.get(),
                totalBatchesFlushed.get(),
                ringBuffer.size(),
                ringBuffer.capacity(),
                Math.round(rate * 100.0) / 100.0,
                Math.round(uptimeSeconds * 100.0) / 100.0,
                lastFlushTimestamp.get()
        );
    }

    private void runFlushLoop() {
        while (!ringBuffer.isClosed() && !Thread.currentThread().isInterrupted()) {
            try {
                List<StoredEvent> batch = ringBuffer.awaitBatch(properties.batchSize(), properties.flushIntervalMs());
                persistBatch(batch);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception ex) {
                log.error("Unexpected error in virtual-thread lakehouse flusher", ex);
            }
        }
    }

    private void flushRemaining() {
        while (true) {
            List<StoredEvent> batch = ringBuffer.drainUpTo(properties.batchSize());
            if (batch.isEmpty()) {
                break;
            }
            persistBatch(batch);
        }
    }

    private int persistBatch(List<StoredEvent> batch) {
        if (batch.isEmpty()) {
            return 0;
        }
        try {
            lakeWriter.writeBatch(batch);
            totalFlushed.addAndGet(batch.size());
            totalBatchesFlushed.incrementAndGet();
            lastFlushTimestamp.set(Instant.now());
            return batch.size();
        } catch (IOException ex) {
            log.error("Failed to write batch of {} events to lakehouse", batch.size(), ex);
            return 0;
        }
    }

    public static class BufferOverflowException extends RuntimeException {
        public BufferOverflowException(String message) {
            super(message);
        }
    }
}

package io.pulseledger.ingestion.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.pulseledger.ingestion.buffer.BoundedRingBuffer;
import io.pulseledger.ingestion.buffer.BoundedRingBuffer.OfferResult;
import io.pulseledger.ingestion.buffer.DeadLetterWriter;
import io.pulseledger.ingestion.buffer.LakeWriter;
import io.pulseledger.ingestion.buffer.ParquetLakeWriter;
import io.pulseledger.ingestion.buffer.PartitionedLakeWriter;
import io.pulseledger.ingestion.config.IngestionProperties;
import io.pulseledger.ingestion.model.EventPayload;
import io.pulseledger.ingestion.model.HealthResponse;
import io.pulseledger.ingestion.model.IngestResponse;
import io.pulseledger.ingestion.model.MetricsResponse;
import io.pulseledger.ingestion.model.StorageFormat;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Coordinates virtual-thread HTTP event buffering, backpressure, DLQ spillover, and Micrometer metrics.
 */
@Service
public class IngestionService {

    private static final Logger log = LoggerFactory.getLogger(IngestionService.class);

    private final IngestionProperties properties;
    private final ExecutorService virtualThreadExecutor;
    private final BoundedRingBuffer<StoredEvent> ringBuffer;
    private final LakeWriter lakeWriter;
    private final DeadLetterWriter deadLetterWriter;
    private final boolean virtualThreadsEnabled;

    private final Instant startedAt = Instant.now();
    private final AtomicLong totalIngested = new AtomicLong(0);
    private final AtomicLong totalFlushed = new AtomicLong(0);
    private final AtomicLong totalRejected = new AtomicLong(0);
    private final AtomicLong totalDropped = new AtomicLong(0);
    private final AtomicLong totalDeadLettered = new AtomicLong(0);
    private final AtomicLong totalBatchesFlushed = new AtomicLong(0);
    private final AtomicInteger activeFlushes = new AtomicInteger(0);
    private final AtomicReference<Instant> lastFlushTimestamp = new AtomicReference<>();

    private final Timer ingestLatencyTimer;
    private final Counter acceptedCounter;
    private final Counter rejectedCounter;
    private final Counter droppedCounter;
    private final DistributionSummary batchSizeSummary;

    private Future<?> flusherTask;

    @Autowired
    public IngestionService(
            IngestionProperties properties,
            ExecutorService virtualThreadExecutor,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            @Value("${spring.threads.virtual.enabled:true}") boolean virtualThreadsEnabled
    ) {
        this(
                properties,
                virtualThreadExecutor,
                createLakeWriter(properties, objectMapper),
                new DeadLetterWriter(Path.of(properties.deadLetterDir()).toAbsolutePath().normalize(), objectMapper),
                meterRegistry,
                virtualThreadsEnabled
        );
    }

    public IngestionService(
            IngestionProperties properties,
            ExecutorService virtualThreadExecutor,
            LakeWriter lakeWriter,
            DeadLetterWriter deadLetterWriter,
            MeterRegistry meterRegistry,
            boolean virtualThreadsEnabled
    ) {
        this.properties = properties;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.lakeWriter = lakeWriter;
        this.deadLetterWriter = deadLetterWriter;
        this.virtualThreadsEnabled = virtualThreadsEnabled;
        this.ringBuffer = new BoundedRingBuffer<>(properties.bufferCapacity(), properties.batchSize());

        this.ingestLatencyTimer = Timer.builder("pulseledger.ingest.latency")
                .description("Latency of inbound event validation and buffering")
                .publishPercentileHistogram()
                .register(meterRegistry);
        this.acceptedCounter = Counter.builder("pulseledger.ingest.accepted")
                .description("Total accepted ingestion events")
                .register(meterRegistry);
        this.rejectedCounter = Counter.builder("pulseledger.ingest.rejected")
                .description("Total rejected ingestion events")
                .register(meterRegistry);
        this.droppedCounter = Counter.builder("pulseledger.ingest.dropped")
                .description("Total evicted events under DROP_OLDEST backpressure")
                .register(meterRegistry);
        this.batchSizeSummary = DistributionSummary.builder("pulseledger.flush.batch.size")
                .description("Distribution of flushed lakehouse batch sizes")
                .register(meterRegistry);

        Gauge.builder("pulseledger.buffer.depth", ringBuffer, BoundedRingBuffer::size)
                .description("Current buffered event count")
                .register(meterRegistry);
        Gauge.builder("pulseledger.buffer.utilization", ringBuffer,
                        buf -> buf.capacity() == 0 ? 0.0 : (double) buf.size() / buf.capacity())
                .description("Ratio of buffered events to capacity")
                .register(meterRegistry);
        Gauge.builder("pulseledger.flush.active", activeFlushes, AtomicInteger::get)
                .description("Number of active virtual-thread lakehouse flushes")
                .register(meterRegistry);
    }

    private static LakeWriter createLakeWriter(IngestionProperties properties, ObjectMapper objectMapper) {
        Path lakePath = Path.of(properties.lakeDir()).toAbsolutePath().normalize();
        if (properties.storageFormat() == StorageFormat.PARQUET) {
            return new ParquetLakeWriter(lakePath);
        }
        return new PartitionedLakeWriter(lakePath, objectMapper);
    }

    @PostConstruct
    public void startFlusher() {
        this.flusherTask = virtualThreadExecutor.submit(this::runFlushLoop);
        log.info(
                "PulseLedger flusher started on virtual thread (lakeDir={}, format={}, policy={}, capacity={}, batchSize={}, flushIntervalMs={})",
                properties.lakeDir(), properties.storageFormat(), properties.overflowPolicy(),
                properties.bufferCapacity(), properties.batchSize(), properties.flushIntervalMs()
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
     * Validates guardrails and buffers an event according to the configured overflow policy.
     */
    public IngestResponse ingest(EventPayload payload) {
        return ingestLatencyTimer.record(() -> {
            payload.validateGuardrails(properties);
            Instant now = Instant.now();
            StoredEvent storedEvent = payload.toStoredEvent(now);

            OfferResult result = ringBuffer.offerWithPolicy(
                    storedEvent, properties.overflowPolicy(), properties.offerTimeoutMs()
            );

            if (result == OfferResult.REJECTED) {
                totalRejected.incrementAndGet();
                rejectedCounter.increment();
                throw new BufferOverflowException("Ingestion buffer is full (capacity=" + ringBuffer.capacity() + ")");
            }
            if (result == OfferResult.DROPPED_OLDEST) {
                totalDropped.incrementAndGet();
                droppedCounter.increment();
            }

            totalIngested.incrementAndGet();
            acceptedCounter.increment();
            String partition = PartitionedLakeWriter.partitionName(storedEvent.timestamp());
            return new IngestResponse("ACCEPTED", storedEvent.eventId(), partition, ringBuffer.size());
        });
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
                totalDropped.get(),
                totalDeadLettered.get(),
                totalBatchesFlushed.get(),
                ringBuffer.size(),
                ringBuffer.capacity(),
                Math.round(rate * 100.0) / 100.0,
                Math.round(uptimeSeconds * 100.0) / 100.0,
                properties.overflowPolicy(),
                properties.storageFormat(),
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
        activeFlushes.incrementAndGet();
        try {
            lakeWriter.writeBatch(batch);
            totalFlushed.addAndGet(batch.size());
            totalBatchesFlushed.incrementAndGet();
            batchSizeSummary.record(batch.size());
            lastFlushTimestamp.set(Instant.now());
            return batch.size();
        } catch (IOException ex) {
            log.error("Failed to write batch of {} events to lakehouse; spilling to dead-letter queue", batch.size(), ex);
            spillToDeadLetter(batch);
            return 0;
        } finally {
            activeFlushes.decrementAndGet();
        }
    }

    private void spillToDeadLetter(List<StoredEvent> batch) {
        if (deadLetterWriter == null) {
            return;
        }
        try {
            deadLetterWriter.writeDeadLetters(batch);
            totalDeadLettered.addAndGet(batch.size());
        } catch (IOException dlqEx) {
            log.error("Failed to write {} events to dead-letter spillover directory", batch.size(), dlqEx);
        }
    }

    public static class BufferOverflowException extends RuntimeException {
        public BufferOverflowException(String message) {
            super(message);
        }
    }
}

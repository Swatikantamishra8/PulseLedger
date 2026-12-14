package io.pulseledger.ingestion.buffer;

import io.pulseledger.ingestion.model.StoredEvent;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;

/**
 * Atomically persists event batches as ZSTD-compressed Apache Parquet files under data/lake/dt=YYYY-MM-DD/.
 * Uses pure Java NIO OutputFile so no Hadoop native binaries (winutils.exe) are required.
 */
public class ParquetLakeWriter implements LakeWriter {

    public static final Schema EVENT_AVRO_SCHEMA = SchemaBuilder.record("PulseLedgerEvent")
            .namespace("io.pulseledger.lakehouse")
            .fields()
            .requiredString("event_id")
            .requiredString("source")
            .requiredString("event_type")
            .requiredDouble("value")
            .requiredString("timestamp")
            .requiredString("ingested_at")
            .name("attributes").type().map().values().stringType().noDefault()
            .endRecord();

    private final Path lakeDir;
    private final CompressionCodecName compressionCodec;
    private final AtomicLong fileSequence = new AtomicLong(0);

    public ParquetLakeWriter(Path lakeDir) {
        this(lakeDir, CompressionCodecName.ZSTD);
    }

    public ParquetLakeWriter(Path lakeDir, CompressionCodecName compressionCodec) {
        this.lakeDir = lakeDir;
        this.compressionCodec = compressionCodec;
    }

    @Override
    public List<Path> writeBatch(List<StoredEvent> events) throws IOException {
        if (events == null || events.isEmpty()) {
            return List.of();
        }
        Files.createDirectories(lakeDir);

        Map<String, List<StoredEvent>> byPartition = PartitionedLakeWriter.groupByPartition(events);
        List<Path> writtenFiles = new ArrayList<>(byPartition.size());
        long epochMillis = System.currentTimeMillis();

        for (Map.Entry<String, List<StoredEvent>> entry : byPartition.entrySet()) {
            Path partitionDir = lakeDir.resolve(entry.getKey());
            Files.createDirectories(partitionDir);

            long seq = fileSequence.incrementAndGet();
            String baseName = "events-" + epochMillis + "-" + seq;
            Path tempFile = partitionDir.resolve("." + baseName + ".tmp");
            Path targetFile = partitionDir.resolve(baseName + ".parquet");

            try (ParquetWriter<GenericRecord> writer = AvroParquetWriter
                    .<GenericRecord>builder(new NioOutputFile(tempFile))
                    .withSchema(EVENT_AVRO_SCHEMA)
                    .withCompressionCodec(compressionCodec)
                    .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                    .build()) {
                for (StoredEvent event : entry.getValue()) {
                    writer.write(toGenericRecord(event));
                }
            }

            PartitionedLakeWriter.atomicMove(tempFile, targetFile);
            writtenFiles.add(targetFile);
        }

        return writtenFiles;
    }

    private static GenericRecord toGenericRecord(StoredEvent event) {
        GenericRecord record = new GenericData.Record(EVENT_AVRO_SCHEMA);
        record.put("event_id", event.eventId());
        record.put("source", event.source());
        record.put("event_type", event.eventType());
        record.put("value", event.value());
        record.put("timestamp", event.timestamp().toString());
        record.put("ingested_at", event.ingestedAt().toString());

        Map<String, String> stringAttrs = new LinkedHashMap<>();
        if (event.attributes() != null) {
            for (Map.Entry<String, Object> attr : event.attributes().entrySet()) {
                stringAttrs.put(attr.getKey(), attr.getValue() == null ? "" : String.valueOf(attr.getValue()));
            }
        }
        record.put("attributes", stringAttrs);
        return record;
    }

    private static final class NioOutputFile implements OutputFile {

        private final Path path;

        private NioOutputFile(Path path) {
            this.path = path;
        }

        @Override
        public PositionOutputStream create(long blockSizeHint) throws IOException {
            return new NioPositionOutputStream(Files.newOutputStream(path));
        }

        @Override
        public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
            return create(blockSizeHint);
        }

        @Override
        public boolean supportsBlockSize() {
            return false;
        }

        @Override
        public long defaultBlockSize() {
            return 0;
        }
    }

    private static final class NioPositionOutputStream extends PositionOutputStream {

        private final BufferedOutputStream out;
        private long pos = 0;

        private NioPositionOutputStream(OutputStream out) {
            this.out = new BufferedOutputStream(out);
        }

        @Override
        public long getPos() {
            return pos;
        }

        @Override
        public void write(int b) throws IOException {
            out.write(b);
            pos++;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            out.write(b, off, len);
            pos += len;
        }

        @Override
        public void flush() throws IOException {
            out.flush();
        }

        @Override
        public void close() throws IOException {
            out.close();
        }
    }
}

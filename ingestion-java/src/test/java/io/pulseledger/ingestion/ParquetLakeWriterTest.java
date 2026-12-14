package io.pulseledger.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulseledger.ingestion.buffer.ParquetLakeWriter;
import io.pulseledger.ingestion.model.StoredEvent;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ParquetLakeWriterTest {

    @TempDir
    Path tempDir;

    @Test
    void writesZstdHivePartitionedParquetFilesReadableBack() throws Exception {
        ParquetLakeWriter writer = new ParquetLakeWriter(tempDir);

        Instant day1 = Instant.parse("2026-12-08T23:50:00Z");
        Instant day2 = Instant.parse("2026-12-09T00:05:00Z");

        List<StoredEvent> events = List.of(
                new StoredEvent("pq-1", "auth-svc", "latency_ms", 12.5, day1, day1, Map.of("region", "us-east")),
                new StoredEvent("pq-2", "checkout-api", "latency_ms", 310.25, day2, day2, Map.of("region", "ap-south")),
                new StoredEvent("pq-3", "checkout-api", "latency_ms", 41.0, day2, day2, Map.of())
        );

        List<Path> written = writer.writeBatch(events);
        assertThat(written).hasSize(2);
        assertThat(tempDir.resolve("dt=2026-12-08")).isDirectory();
        assertThat(tempDir.resolve("dt=2026-12-09")).isDirectory();

        Path day2File = written.stream()
                .filter(p -> p.toString().contains("dt=2026-12-09"))
                .findFirst()
                .orElseThrow();
        assertThat(day2File.getFileName().toString()).endsWith(".parquet");

        List<GenericRecord> records = new ArrayList<>();
        try (ParquetReader<GenericRecord> reader = AvroParquetReader.<GenericRecord>builder(new NioInputFile(day2File))
                .build()) {
            GenericRecord rec;
            while ((rec = reader.read()) != null) {
                records.add(rec);
            }
        }

        assertThat(records).hasSize(2);
        assertThat(records.get(0).get("event_id").toString()).isEqualTo("pq-2");
        assertThat((Double) records.get(0).get("value")).isEqualTo(310.25);

        try (var stream = Files.walk(tempDir)) {
            assertThat(stream.filter(p -> p.getFileName().toString().endsWith(".tmp")).toList()).isEmpty();
        }
    }

    private static final class NioInputFile implements InputFile {
        private final Path path;

        private NioInputFile(Path path) {
            this.path = path;
        }

        @Override
        public long getLength() throws IOException {
            return Files.size(path);
        }

        @Override
        public SeekableInputStream newStream() throws IOException {
            SeekableByteChannel channel = Files.newByteChannel(path, StandardOpenOption.READ);
            return new DelegatingSeekableInputStream(java.nio.channels.Channels.newInputStream(channel)) {
                @Override
                public long getPos() throws IOException {
                    return channel.position();
                }

                @Override
                public void seek(long newPos) throws IOException {
                    channel.position(newPos);
                }

                @Override
                public int read(ByteBuffer buf) throws IOException {
                    return channel.read(buf);
                }
            };
        }
    }
}

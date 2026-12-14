package io.pulseledger.ingestion.buffer;

import io.pulseledger.ingestion.model.StoredEvent;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * Abstraction for persisting event batches to the partitioned lakehouse.
 */
public interface LakeWriter {

    List<Path> writeBatch(List<StoredEvent> events) throws IOException;
}

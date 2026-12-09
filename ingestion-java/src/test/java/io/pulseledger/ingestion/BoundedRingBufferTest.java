package io.pulseledger.ingestion.buffer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;

class BoundedRingBufferTest {

    @Test
    void offerAndDrainRespectFifoAndCapacity() {
        BoundedRingBuffer<String> buffer = new BoundedRingBuffer<>(3, 2);

        assertThat(buffer.offer("e1")).isTrue();
        assertThat(buffer.offer("e2")).isTrue();
        assertThat(buffer.offer("e3")).isTrue();
        assertThat(buffer.offer("e4")).isFalse();
        assertThat(buffer.size()).isEqualTo(3);

        assertThat(buffer.drainUpTo(2)).containsExactly("e1", "e2");
        assertThat(buffer.size()).isEqualTo(1);

        // Wrap-around insert
        assertThat(buffer.offer("e4")).isTrue();
        assertThat(buffer.offer("e5")).isTrue();
        assertThat(buffer.drainUpTo(10)).containsExactly("e3", "e4", "e5");
        assertThat(buffer.size()).isZero();
    }

    @Test
    void concurrentVirtualThreadsPreserveAllAcceptedItems() throws Exception {
        int threads = 20;
        int itemsPerThread = 50;
        BoundedRingBuffer<Integer> buffer = new BoundedRingBuffer<>(2000, 100);
        CountDownLatch latch = new CountDownLatch(threads);

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int t = 0; t < threads; t++) {
                final int base = t * itemsPerThread;
                executor.submit(() -> {
                    try {
                        for (int i = 0; i < itemsPerThread; i++) {
                            assertThat(buffer.offer(base + i)).isTrue();
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }
            latch.await();
        }

        List<Integer> drained = new ArrayList<>();
        while (buffer.size() > 0) {
            drained.addAll(buffer.drainUpTo(128));
        }

        assertThat(drained).hasSize(threads * itemsPerThread);
        assertThat(drained).doesNotHaveDuplicates();
    }
}

package io.pulseledger.ingestion.buffer;

import io.pulseledger.ingestion.model.OverflowPolicy;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Lock-based bounded circular ring buffer optimized for Java 21 Virtual Threads.
 * Uses ReentrantLock instead of synchronized monitors to avoid carrier-thread pinning.
 */
public class BoundedRingBuffer<T> {

    public enum OfferResult {
        ACCEPTED,
        DROPPED_OLDEST,
        REJECTED
    }

    private final Object[] items;
    private final int capacity;
    private final int batchNotifyThreshold;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition flushTrigger = lock.newCondition();
    private final Condition notFull = lock.newCondition();

    private int head = 0;
    private int tail = 0;
    private int count = 0;
    private volatile boolean closed = false;

    public BoundedRingBuffer(int capacity, int batchNotifyThreshold) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        if (batchNotifyThreshold <= 0) {
            throw new IllegalArgumentException("batchNotifyThreshold must be > 0");
        }
        this.capacity = capacity;
        this.batchNotifyThreshold = Math.min(batchNotifyThreshold, capacity);
        this.items = new Object[capacity];
    }

    /**
     * Enqueues an item without blocking using REJECT_429 semantics. Returns false if full or closed.
     */
    public boolean offer(T item) {
        return offerWithPolicy(item, OverflowPolicy.REJECT_429, 0L) != OfferResult.REJECTED;
    }

    /**
     * Enqueues an item according to the configured overflow strategy.
     */
    public OfferResult offerWithPolicy(T item, OverflowPolicy policy, long timeoutMillis) {
        Objects.requireNonNull(item, "item must not be null");
        OverflowPolicy effectivePolicy = (policy == null) ? OverflowPolicy.REJECT_429 : policy;

        lock.lock();
        try {
            if (closed) {
                return OfferResult.REJECTED;
            }

            if (count == capacity) {
                switch (effectivePolicy) {
                    case REJECT_429 -> {
                        return OfferResult.REJECTED;
                    }
                    case DROP_OLDEST -> {
                        items[head] = null;
                        head = (head + 1) % capacity;
                        count--;
                        appendLocked(item);
                        return OfferResult.DROPPED_OLDEST;
                    }
                    case BLOCK_WITH_TIMEOUT -> {
                        long remainingNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(1L, timeoutMillis));
                        while (!closed && count == capacity && remainingNanos > 0L) {
                            try {
                                remainingNanos = notFull.awaitNanos(remainingNanos);
                            } catch (InterruptedException ex) {
                                Thread.currentThread().interrupt();
                                return OfferResult.REJECTED;
                            }
                        }
                        if (closed || count == capacity) {
                            return OfferResult.REJECTED;
                        }
                    }
                }
            }

            appendLocked(item);
            return OfferResult.ACCEPTED;
        } finally {
            lock.unlock();
        }
    }

    private void appendLocked(T item) {
        items[tail] = item;
        tail = (tail + 1) % capacity;
        count++;
        if (count >= batchNotifyThreshold) {
            flushTrigger.signal();
        }
    }

    /**
     * Waits up to timeoutMillis for a full batch or until at least one item is available
     * when the timeout elapses, then drains up to maxElements in FIFO order.
     */
    public List<T> awaitBatch(int maxElements, long timeoutMillis) throws InterruptedException {
        if (maxElements <= 0) {
            throw new IllegalArgumentException("maxElements must be > 0");
        }
        long remainingNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(1L, timeoutMillis));
        lock.lock();
        try {
            while (!closed && count < batchNotifyThreshold && remainingNanos > 0L) {
                remainingNanos = flushTrigger.awaitNanos(remainingNanos);
            }
            if (count == 0) {
                return List.of();
            }
            return drainLocked(maxElements);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Immediately drains up to maxElements without waiting.
     */
    public List<T> drainUpTo(int maxElements) {
        if (maxElements <= 0) {
            throw new IllegalArgumentException("maxElements must be > 0");
        }
        lock.lock();
        try {
            if (count == 0) {
                return List.of();
            }
            return drainLocked(maxElements);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Marks the buffer closed and wakes any waiting flusher or producer threads.
     */
    public void close() {
        lock.lock();
        try {
            closed = true;
            flushTrigger.signalAll();
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return count;
        } finally {
            lock.unlock();
        }
    }

    public int capacity() {
        return capacity;
    }

    public boolean isClosed() {
        return closed;
    }

    @SuppressWarnings("unchecked")
    private List<T> drainLocked(int maxElements) {
        int toDrain = Math.min(count, maxElements);
        List<T> batch = new ArrayList<>(toDrain);
        for (int i = 0; i < toDrain; i++) {
            T item = (T) items[head];
            items[head] = null;
            head = (head + 1) % capacity;
            count--;
            batch.add(item);
        }
        if (toDrain > 0) {
            notFull.signalAll();
        }
        return batch;
    }
}

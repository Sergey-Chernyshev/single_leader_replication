package org.example.node.storage;

import java.util.concurrent.atomic.AtomicLong;

public class LamportClock {
    private final AtomicLong counter = new AtomicLong(0);

    /** Increment for local event, return new value. */
    public long tick() {
        return counter.incrementAndGet();
    }

    /** Update on receiving remote timestamp, return new local value. */
    public long update(long remoteTimestamp) {
        while (true) {
            long current = counter.get();
            long newValue = Math.max(current, remoteTimestamp) + 1;
            if (counter.compareAndSet(current, newValue)) {
                return newValue;
            }
        }
    }

    public long current() {
        return counter.get();
    }
}

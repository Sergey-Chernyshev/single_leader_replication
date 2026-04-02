package org.example.node.storage;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class LamportClockTest {

    @Test
    void tickIncrements() {
        LamportClock clock = new LamportClock();
        assertEquals(0, clock.current());
        assertEquals(1, clock.tick());
        assertEquals(2, clock.tick());
        assertEquals(3, clock.tick());
    }

    @Test
    void updateWithLowerRemote() {
        LamportClock clock = new LamportClock();
        // Advance local to 5
        for (int i = 0; i < 5; i++) clock.tick();
        assertEquals(5, clock.current());
        long result = clock.update(3);
        assertEquals(6, result);
    }

    @Test
    void updateWithHigherRemote() {
        LamportClock clock = new LamportClock();
        // Advance local to 3
        for (int i = 0; i < 3; i++) clock.tick();
        assertEquals(3, clock.current());
        long result = clock.update(10);
        assertEquals(11, result);
    }

    @Test
    void updateWithEqualRemote() {
        LamportClock clock = new LamportClock();
        // Advance local to 5
        for (int i = 0; i < 5; i++) clock.tick();
        assertEquals(5, clock.current());
        long result = clock.update(5);
        assertEquals(6, result);
    }

    @Test
    void currentDoesNotIncrement() {
        LamportClock clock = new LamportClock();
        clock.tick();
        clock.tick();
        assertEquals(2, clock.current());
        assertEquals(2, clock.current());
        assertEquals(2, clock.current());
    }

    @Test
    void threadSafetyConcurrentTicks() throws Exception {
        LamportClock clock = new LamportClock();
        int threadCount = 100;
        ExecutorService executor = Executors.newFixedThreadPool(10);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threadCount; i++) {
            futures.add(executor.submit(clock::tick));
        }

        for (Future<?> f : futures) {
            f.get();
        }

        executor.shutdown();
        assertEquals(100, clock.current());
    }
}

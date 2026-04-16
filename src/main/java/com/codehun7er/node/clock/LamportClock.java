package com.codehun7er.node.clock;

import java.util.concurrent.atomic.AtomicLong;

public class LamportClock {
    private final AtomicLong counter = new AtomicLong(0);

    public long tick() {
        return counter.incrementAndGet();
    }

    public long merge(long remoteLamport) {
        return counter.accumulateAndGet(remoteLamport, (current, remote) -> Math.max(current, remote) + 1);
    }

    public long current() {
        return counter.get();
    }

    public void reset() {
        counter.set(0);
    }
}

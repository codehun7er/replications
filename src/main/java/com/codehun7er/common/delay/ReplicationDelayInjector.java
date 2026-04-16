package com.codehun7er.common.delay;

import com.codehun7er.node.replication.ReplicationConfig;

import java.util.concurrent.ThreadLocalRandom;

public final class ReplicationDelayInjector {
    private ReplicationDelayInjector() {
    }

    public static void applyConfiguredDelay(ReplicationConfig replicationConfig) {
        if (replicationConfig == null) {
            return;
        }

        int minimumDelayMilliseconds = replicationConfig.getReplicationDelayMinimumMilliseconds();
        int maximumDelayMilliseconds = replicationConfig.getReplicationDelayMaximumMilliseconds();
        if (maximumDelayMilliseconds <= 0) {
            return;
        }

        int randomDelayMilliseconds;
        if (minimumDelayMilliseconds >= maximumDelayMilliseconds) {
            randomDelayMilliseconds = maximumDelayMilliseconds;
        } else {
            randomDelayMilliseconds = ThreadLocalRandom.current().nextInt(minimumDelayMilliseconds, maximumDelayMilliseconds + 1);
        }

        sleepQuietly(randomDelayMilliseconds);
    }

    private static void sleepQuietly(int milliseconds) {
        try {
            Thread.sleep(milliseconds);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
        }
    }
}

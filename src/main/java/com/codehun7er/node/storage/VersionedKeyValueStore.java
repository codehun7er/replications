package com.codehun7er.node.storage;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class VersionedKeyValueStore {
    private final ConcurrentHashMap<String, VersionedValue> versionedValueByKey = new ConcurrentHashMap<>();
    private final AtomicLong conflictCount = new AtomicLong(0);
    private final AtomicLong overwriteCount = new AtomicLong(0);
    private final AtomicLong totalPutCount = new AtomicLong(0);

    public boolean putIfWins(String key, VersionedValue candidate) {
        boolean[] applied = {false};
        boolean[] wasConflict = {false};
        versionedValueByKey.compute(key, (k, existing) -> {
            totalPutCount.incrementAndGet();
            if (existing == null) {
                applied[0] = true;
                return candidate;
            }
            if (!existing.nodeId().equals(candidate.nodeId())) {
                wasConflict[0] = true;
            }
            if (candidate.winsOver(existing)) {
                applied[0] = true;
                overwriteCount.incrementAndGet();
                return candidate;
            }
            return existing;
        });
        if (wasConflict[0]) {
            conflictCount.incrementAndGet();
        }
        return applied[0];
    }

    public VersionedValue get(String key) {
        return versionedValueByKey.get(key);
    }

    public Map<String, VersionedValue> snapshot() {
        return new LinkedHashMap<>(versionedValueByKey);
    }

    public long getConflictCount() {
        return conflictCount.get();
    }

    public long getOverwriteCount() {
        return overwriteCount.get();
    }

    public long getTotalPutCount() {
        return totalPutCount.get();
    }

    public void resetMetrics() {
        conflictCount.set(0);
        overwriteCount.set(0);
        totalPutCount.set(0);
    }

    public void clear() {
        versionedValueByKey.clear();
        resetMetrics();
    }
}

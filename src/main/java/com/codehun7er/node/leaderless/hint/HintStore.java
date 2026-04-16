package com.codehun7er.node.leaderless.hint;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class HintStore {
    private final Map<String, List<HintRecord>> hintsByIntendedHomeNodeId = new ConcurrentHashMap<>();

    public synchronized void store(HintRecord hintRecord) {
        hintsByIntendedHomeNodeId
                .computeIfAbsent(hintRecord.intendedHomeNodeId(), ignoredKey -> new ArrayList<>())
                .add(hintRecord);
    }

    public synchronized List<HintRecord> drainForHomeReplica(String intendedHomeNodeId) {
        List<HintRecord> drainedHints = hintsByIntendedHomeNodeId.remove(intendedHomeNodeId);
        return drainedHints == null ? Collections.emptyList() : drainedHints;
    }

    public synchronized Map<String, List<HintRecord>> snapshot() {
        Map<String, List<HintRecord>> snapshotMap = new LinkedHashMap<>();
        for (Map.Entry<String, List<HintRecord>> entry : hintsByIntendedHomeNodeId.entrySet()) {
            snapshotMap.put(entry.getKey(), new ArrayList<>(entry.getValue()));
        }
        return snapshotMap;
    }

    public synchronized int totalHintCount() {
        int totalHintCount = 0;
        for (List<HintRecord> hintRecords : hintsByIntendedHomeNodeId.values()) {
            totalHintCount += hintRecords.size();
        }
        return totalHintCount;
    }

    public synchronized void clear() {
        hintsByIntendedHomeNodeId.clear();
    }
}

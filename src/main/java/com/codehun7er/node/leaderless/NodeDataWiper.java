package com.codehun7er.node.leaderless;

import com.codehun7er.node.leaderless.hint.HintStore;
import com.codehun7er.node.storage.KeyValueStore;
import com.codehun7er.node.storage.SeenOperationRegistry;
import com.codehun7er.node.storage.VersionedKeyValueStore;

public class NodeDataWiper {
    private final KeyValueStore keyValueStore;
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final HintStore hintStore;
    private final SeenOperationRegistry seenOperationRegistry;

    public NodeDataWiper(KeyValueStore keyValueStore,
                          VersionedKeyValueStore versionedKeyValueStore,
                          HintStore hintStore,
                          SeenOperationRegistry seenOperationRegistry) {
        this.keyValueStore = keyValueStore;
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.hintStore = hintStore;
        this.seenOperationRegistry = seenOperationRegistry;
    }

    public void wipeAll() {
        keyValueStore.clear();
        versionedKeyValueStore.clear();
        hintStore.clear();
        seenOperationRegistry.clear();
    }
}

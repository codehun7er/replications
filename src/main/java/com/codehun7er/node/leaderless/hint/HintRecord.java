package com.codehun7er.node.leaderless.hint;

import com.codehun7er.node.storage.VersionedValue;

public record HintRecord(String operationId,
                          String key,
                          VersionedValue versionedValue,
                          String intendedHomeNodeId) {
}

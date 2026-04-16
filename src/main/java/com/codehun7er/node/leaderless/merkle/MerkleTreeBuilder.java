package com.codehun7er.node.leaderless.merkle;

import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class MerkleTreeBuilder {
    private static final String FIELD_SEPARATOR = "|";
    private static final String RECORD_SEPARATOR = "\n";

    private MerkleTreeBuilder() {
    }

    public static MerkleTree buildFromStore(VersionedKeyValueStore versionedKeyValueStore) {
        return buildFromSnapshot(versionedKeyValueStore.snapshot());
    }

    public static MerkleTree buildFromSnapshot(Map<String, VersionedValue> keyValueSnapshot) {

        List<TreeMap<String, RecordView>> bucketedRecords = new ArrayList<>(MerkleTree.BUCKET_COUNT);
        for (int bucketIndex = 0; bucketIndex < MerkleTree.BUCKET_COUNT; bucketIndex++) {
            bucketedRecords.add(new TreeMap<>());
        }
        for (Map.Entry<String, VersionedValue> entry : keyValueSnapshot.entrySet()) {
            int bucketIndex = bucketIndexFor(entry.getKey());
            bucketedRecords.get(bucketIndex).put(entry.getKey(),
                    new RecordView(entry.getKey(), entry.getValue()));
        }

        byte[][] leafBucketHashes = new byte[MerkleTree.BUCKET_COUNT][];
        for (int bucketIndex = 0; bucketIndex < MerkleTree.BUCKET_COUNT; bucketIndex++) {
            leafBucketHashes[bucketIndex] = hashBucket(bucketedRecords.get(bucketIndex).values());
        }

        byte[] rootHash = foldBinaryTree(leafBucketHashes);
        return new MerkleTree(leafBucketHashes, rootHash);
    }

    public static int bucketIndexFor(String key) {
        return Math.floorMod(key.hashCode(), MerkleTree.BUCKET_COUNT);
    }

    public static byte[] hashBucket(Iterable<RecordView> recordViewsSortedByKey) {
        StringBuilder canonicalBucketContent = new StringBuilder();
        List<RecordView> sortedRecords = new ArrayList<>();
        for (RecordView recordView : recordViewsSortedByKey) {
            sortedRecords.add(recordView);
        }
        sortedRecords.sort(Comparator.comparing(RecordView::key));
        for (RecordView recordView : sortedRecords) {
            String operationId = recordView.versionedValue().operationId() == null
                    ? ""
                    : recordView.versionedValue().operationId();
            canonicalBucketContent
                    .append(recordView.key()).append(FIELD_SEPARATOR)
                    .append(recordView.versionedValue().value()).append(FIELD_SEPARATOR)
                    .append(recordView.versionedValue().lamport()).append(FIELD_SEPARATOR)
                    .append(recordView.versionedValue().nodeId()).append(FIELD_SEPARATOR)
                    .append(operationId)
                    .append(RECORD_SEPARATOR);
        }
        return sha256(canonicalBucketContent.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] foldBinaryTree(byte[][] leafBucketHashes) {
        byte[][] currentLevel = leafBucketHashes;
        while (currentLevel.length > 1) {
            int nextLevelLength = currentLevel.length / 2;
            byte[][] nextLevel = new byte[nextLevelLength][];
            for (int pairIndex = 0; pairIndex < nextLevelLength; pairIndex++) {
                byte[] leftHash = currentLevel[pairIndex * 2];
                byte[] rightHash = currentLevel[pairIndex * 2 + 1];
                byte[] concatenated = new byte[leftHash.length + rightHash.length];
                System.arraycopy(leftHash, 0, concatenated, 0, leftHash.length);
                System.arraycopy(rightHash, 0, concatenated, leftHash.length, rightHash.length);
                nextLevel[pairIndex] = sha256(concatenated);
            }
            currentLevel = nextLevel;
        }
        return currentLevel[0];
    }

    private static byte[] sha256(byte[] input) {
        try {
            MessageDigest sha256Digest = MessageDigest.getInstance("SHA-256");
            return sha256Digest.digest(input);
        } catch (NoSuchAlgorithmException noSuchAlgorithmException) {
            throw new IllegalStateException("SHA-256 must be available on every JVM", noSuchAlgorithmException);
        }
    }

    public record RecordView(String key, VersionedValue versionedValue) {
    }
}

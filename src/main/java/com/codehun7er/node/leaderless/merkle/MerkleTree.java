package com.codehun7er.node.leaderless.merkle;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

public final class MerkleTree {
    public static final int BUCKET_COUNT = 16;

    private final byte[][] leafBucketHashes;
    private final byte[] rootHash;

    public MerkleTree(byte[][] leafBucketHashes, byte[] rootHash) {
        if (leafBucketHashes.length != BUCKET_COUNT) {
            throw new IllegalArgumentException("Merkle tree expects exactly " + BUCKET_COUNT + " leaf buckets");
        }
        this.leafBucketHashes = leafBucketHashes;
        this.rootHash = rootHash;
    }

    public byte[] getRootHash() {
        return rootHash.clone();
    }

    public String getRootHashHex() {
        return HexFormat.of().formatHex(rootHash);
    }

    public List<String> getLeafHashesHex() {
        String[] hexHashes = new String[BUCKET_COUNT];
        HexFormat hexFormat = HexFormat.of();
        for (int bucketIndex = 0; bucketIndex < BUCKET_COUNT; bucketIndex++) {
            hexHashes[bucketIndex] = hexFormat.formatHex(leafBucketHashes[bucketIndex]);
        }
        return Arrays.asList(hexHashes);
    }

    public byte[] getLeafHash(int bucketIndex) {
        return leafBucketHashes[bucketIndex].clone();
    }
}

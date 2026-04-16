package com.codehun7er.node.leaderless.merkle;

import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class MerkleTreeBuilderTest {

    @Test
    void emptyStoreShouldProduceDeterministicRoot() {
        MerkleTree firstEmptyTree = MerkleTreeBuilder.buildFromStore(new VersionedKeyValueStore());
        MerkleTree secondEmptyTree = MerkleTreeBuilder.buildFromStore(new VersionedKeyValueStore());
        assertThat(firstEmptyTree.getRootHashHex()).isEqualTo(secondEmptyTree.getRootHashHex());
        assertThat(firstEmptyTree.getLeafHashesHex()).hasSize(MerkleTree.BUCKET_COUNT);
    }

    @Test
    void identicalStoresShouldProduceIdenticalRoot() {
        VersionedKeyValueStore firstStore = new VersionedKeyValueStore();
        VersionedKeyValueStore secondStore = new VersionedKeyValueStore();
        firstStore.putIfWins("alpha", new VersionedValue("A1", 1, "h1"));
        firstStore.putIfWins("beta", new VersionedValue("B1", 2, "h2"));
        secondStore.putIfWins("beta", new VersionedValue("B1", 2, "h2"));
        secondStore.putIfWins("alpha", new VersionedValue("A1", 1, "h1"));

        MerkleTree firstTree = MerkleTreeBuilder.buildFromStore(firstStore);
        MerkleTree secondTree = MerkleTreeBuilder.buildFromStore(secondStore);
        assertThat(firstTree.getRootHashHex()).isEqualTo(secondTree.getRootHashHex());
    }

    @Test
    void divergentStoresShouldProduceDifferentRoots() {
        VersionedKeyValueStore firstStore = new VersionedKeyValueStore();
        VersionedKeyValueStore secondStore = new VersionedKeyValueStore();
        firstStore.putIfWins("alpha", new VersionedValue("A1", 1, "h1"));
        secondStore.putIfWins("alpha", new VersionedValue("A2", 1, "h1"));

        MerkleTree firstTree = MerkleTreeBuilder.buildFromStore(firstStore);
        MerkleTree secondTree = MerkleTreeBuilder.buildFromStore(secondStore);
        assertThat(firstTree.getRootHashHex()).isNotEqualTo(secondTree.getRootHashHex());
    }

    @Test
    void addingRecordShouldOnlyAffectOneBucket() {
        VersionedKeyValueStore beforeStore = new VersionedKeyValueStore();
        beforeStore.putIfWins("alpha", new VersionedValue("A1", 1, "h1"));
        MerkleTree beforeTree = MerkleTreeBuilder.buildFromStore(beforeStore);

        VersionedKeyValueStore afterStore = new VersionedKeyValueStore();
        afterStore.putIfWins("alpha", new VersionedValue("A1", 1, "h1"));
        afterStore.putIfWins("omega", new VersionedValue("Z1", 5, "h4"));
        MerkleTree afterTree = MerkleTreeBuilder.buildFromStore(afterStore);

        int omegaBucketIndex = MerkleTreeBuilder.bucketIndexFor("omega");
        int changedBuckets = 0;
        for (int bucketIndex = 0; bucketIndex < MerkleTree.BUCKET_COUNT; bucketIndex++) {
            if (!beforeTree.getLeafHashesHex().get(bucketIndex).equals(afterTree.getLeafHashesHex().get(bucketIndex))) {
                changedBuckets++;
            }
        }

        int alphaBucketIndex = MerkleTreeBuilder.bucketIndexFor("alpha");
        int expectedChangedBuckets = (alphaBucketIndex == omegaBucketIndex) ? 1 : 1;
        assertThat(changedBuckets).isEqualTo(expectedChangedBuckets);
        assertThat(beforeTree.getRootHashHex()).isNotEqualTo(afterTree.getRootHashHex());
    }
}

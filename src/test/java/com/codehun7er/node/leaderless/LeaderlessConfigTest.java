package com.codehun7er.node.leaderless;

import com.codehun7er.common.protocol.WriteQuorumMode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LeaderlessConfigTest {
    private static final List<String> FIVE_HOME_REPLICA_IDS = List.of("h1", "h2", "h3", "h4", "h5");
    private static final List<String> TWO_SPARE_IDS = List.of("s1", "s2");

    @Test
    void shouldAcceptValidStrictConfiguration() {
        LeaderlessConfig leaderlessConfig = new LeaderlessConfig(FIVE_HOME_REPLICA_IDS, TWO_SPARE_IDS, 3, 3, WriteQuorumMode.STRICT);
        leaderlessConfig.validateForLeaderlessMode();
        assertThat(leaderlessConfig.getWriteQuorum()).isEqualTo(3);
        assertThat(leaderlessConfig.getReadQuorum()).isEqualTo(3);
        assertThat(leaderlessConfig.isHomeReplica("h3")).isTrue();
        assertThat(leaderlessConfig.isSpareNode("s1")).isTrue();
    }

    @Test
    void shouldRejectWhenSumOfQuorumsIsNotGreaterThanN() {
        LeaderlessConfig leaderlessConfig = new LeaderlessConfig(FIVE_HOME_REPLICA_IDS, TWO_SPARE_IDS, 2, 2, WriteQuorumMode.STRICT);
        assertThatThrownBy(leaderlessConfig::validateForLeaderlessMode)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("W + R > 5");
    }

    @Test
    void shouldRejectWhenHomeReplicaCountIsNotFive() {
        LeaderlessConfig leaderlessConfig = new LeaderlessConfig(List.of("h1", "h2", "h3", "h4"), TWO_SPARE_IDS, 3, 3, WriteQuorumMode.STRICT);
        assertThatThrownBy(leaderlessConfig::validateForLeaderlessMode)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exactly 5 home replicas");
    }

    @Test
    void shouldRejectWhenSpareCountIsNotTwo() {
        LeaderlessConfig leaderlessConfig = new LeaderlessConfig(FIVE_HOME_REPLICA_IDS, List.of("s1"), 3, 3, WriteQuorumMode.STRICT);
        assertThatThrownBy(leaderlessConfig::validateForLeaderlessMode)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exactly 2 spare nodes");
    }

    @Test
    void shouldRejectWhenSpareNodeIsAlsoHomeReplica() {
        LeaderlessConfig leaderlessConfig = new LeaderlessConfig(FIVE_HOME_REPLICA_IDS, List.of("h1", "s2"), 3, 3, WriteQuorumMode.STRICT);
        assertThatThrownBy(leaderlessConfig::validateForLeaderlessMode)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot simultaneously");
    }

    @Test
    void shouldRejectWriteQuorumOutsideOfValidRange() {
        LeaderlessConfig leaderlessConfig = new LeaderlessConfig(FIVE_HOME_REPLICA_IDS, TWO_SPARE_IDS, 6, 3, WriteQuorumMode.STRICT);
        assertThatThrownBy(leaderlessConfig::validateForLeaderlessMode)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Write quorum");
    }

    @Test
    void shouldRejectDuplicatedHomeReplicaIds() {
        LeaderlessConfig leaderlessConfig = new LeaderlessConfig(List.of("h1", "h1", "h3", "h4", "h5"), TWO_SPARE_IDS, 3, 3, WriteQuorumMode.STRICT);
        assertThatThrownBy(leaderlessConfig::validateForLeaderlessMode)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate");
    }
}

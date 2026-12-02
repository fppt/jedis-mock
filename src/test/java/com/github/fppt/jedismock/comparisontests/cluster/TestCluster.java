package com.github.fppt.jedismock.comparisontests.cluster;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
public class TestCluster {
    @Test
    void testClusterInNonClusterMode(Jedis jedis) {
        assertThatThrownBy(jedis::clusterMyId)
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR This instance has cluster support disabled");
    }
}

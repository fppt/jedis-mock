package com.github.fppt.jedismock.comparisontests.cluster;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

@KeyValueStoresComparisonTest
public class TestCluster {
    @Test
    void testClusterInNonClusterMode(Jedis jedis) {
        assertThatThrownBy(jedis::clusterMyId)
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR This instance has cluster support disabled");
    }
}

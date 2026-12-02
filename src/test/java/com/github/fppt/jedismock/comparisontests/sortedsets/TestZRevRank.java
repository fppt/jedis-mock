package com.github.fppt.jedismock.comparisontests.sortedsets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;

@ComparisonTest(source = KeyValueStore.class)
public class TestZRevRank {

    private static final String ZSET_KEY = "myzset";

    @BeforeEach
    public void setUp(Jedis jedis) {
        jedis.zadd(ZSET_KEY, 2, "bbb");
        jedis.zadd(ZSET_KEY, 3, "ccc");
        jedis.zadd(ZSET_KEY, 1, "aaa");
        jedis.zadd(ZSET_KEY, 5, "yyy");
        jedis.zadd(ZSET_KEY, 4, "xxx");
    }

    @Test
    public void getFirstRank(Jedis jedis) {
        assertThat(jedis.zrevrank(ZSET_KEY, "aaa")).isEqualTo(4);
    }
}

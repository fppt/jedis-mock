package com.github.fppt.jedismock.comparisontests.sortedsets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@ComparisonTest(source = KeyValueStore.class)
public class TestZMScore {

    private static final String ZSET_KEY = "myzset";

    @Test
    public void testZScoreNotExistKey(Jedis jedis) {
        List<Double> expected = new ArrayList<>();
        expected.add(null);
        assertThat(jedis.zmscore(ZSET_KEY, "a")).isEqualTo(expected);
    }

    @Test
    public void testZScoreNotExistMember(Jedis jedis) {
        jedis.zadd(ZSET_KEY, 1, "a");
        jedis.zadd(ZSET_KEY, 2, "b");
        List<Double> expected = new ArrayList<>();
        expected.add(1.0);
        expected.add(null);
        expected.add(2.0);
        assertThat(jedis.zmscore(ZSET_KEY, "a", "c", "b")).isEqualTo(expected);
    }

    @Test
    public void testZScoreOK(Jedis jedis) {
        jedis.zadd(ZSET_KEY, 2, "a");
        List<Double> expected = new ArrayList<>();
        expected.add(2.0);
        assertThat(jedis.zmscore(ZSET_KEY, "a")).isEqualTo(expected);
    }

    @Test
    public void testZMScoreFractionalScores(Jedis jedis) {
        jedis.zadd(ZSET_KEY, 1.5, "a");
        jedis.zadd(ZSET_KEY, -0.25, "b");
        jedis.zadd(ZSET_KEY, 3, "c");
        assertThat(jedis.zmscore(ZSET_KEY, "a", "b", "c")).containsExactly(1.5, -0.25, 3.0);
    }
}

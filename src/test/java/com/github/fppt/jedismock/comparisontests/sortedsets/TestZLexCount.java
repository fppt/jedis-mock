package com.github.fppt.jedismock.comparisontests.sortedsets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
public class TestZLexCount {

    private static final String ZSET_KEY = "myzset";

    @BeforeEach
    public void setUp(Jedis jedis) {
        Map<String, Double> members = new HashMap<>();
        members.put("alpha", 0d);
        members.put("bar", 0d);
        members.put("cool", 0d);
        members.put("down", 0d);
        members.put("elephant", 0d);
        members.put("foo", 0d);
        members.put("great", 0d);
        members.put("hill", 0d);
        members.put("omega", 0d);
        long result = jedis.zadd(ZSET_KEY, members);
        assertThat(result).isEqualTo(9L);
    }

    @Test
    public void testZLexCountNonExistingKey(Jedis jedis) {
        assertThat(jedis.zlexcount("nosuchkey", "-", "+")).isEqualTo(0);
        assertThat(jedis.zlexcount("nosuchkey", "[a", "(b")).isEqualTo(0);
    }

    @Test
    public void testZLexCountAllElements(Jedis jedis) {
        assertThat(jedis.zlexcount(ZSET_KEY, "-", "+")).isEqualTo(9);
    }

    @Test
    public void testZLexCountNoneElements(Jedis jedis) {
        assertThat(jedis.zlexcount(ZSET_KEY, "+", "-")).isEqualTo(0);
    }

    @Test
    public void testZLexCountStartPositiveInfinite(Jedis jedis) {
        assertThat(jedis.zlexcount(ZSET_KEY, "+", "[c")).isEqualTo(0);
    }

    @Test
    public void testZLexCountFinishNegativeInfinite(Jedis jedis) {
        assertThat(jedis.zlexcount(ZSET_KEY, "[c", "-")).isEqualTo(0);
    }

    @Test
    public void testZLexCountIncludeTwoBounds(Jedis jedis) {
        assertThat(jedis.zlexcount(ZSET_KEY, "[bar", "[foo")).isEqualTo(5);
    }

    @Test
    public void testZLexCountIncludeStartBound(Jedis jedis) {
        assertThat(jedis.zlexcount(ZSET_KEY, "[bar", "(foo")).isEqualTo(4);
    }

    @Test
    public void testZLexCountIncludeFinishBound(Jedis jedis) {
        assertThat(jedis.zlexcount(ZSET_KEY, "(bar", "[foo")).isEqualTo(4);
    }

    @Test
    public void testZLexCountNotIncludeBounds(Jedis jedis) {
        assertThat(jedis.zlexcount(ZSET_KEY, "(bar", "(foo")).isEqualTo(3);
    }

    @Test
    public void testZLexCountErrorMinValue(Jedis jedis) {
        assertThatThrownBy(() -> jedis.zlexcount(ZSET_KEY, "bar", "(foo"))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    public void testZLexCountErrorMaxValue(Jedis jedis) {
        assertThatThrownBy(() -> jedis.zlexcount(ZSET_KEY, "(bar", "foo"))
                .isInstanceOf(RuntimeException.class);
    }
}

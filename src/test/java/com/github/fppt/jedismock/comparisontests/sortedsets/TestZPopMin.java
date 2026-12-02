package com.github.fppt.jedismock.comparisontests.sortedsets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.resps.Tuple;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
public class TestZPopMin {

    private static final String ZSET_KEY = "myzset";

    @Test
    public void testZPopMinFromSingleKey(Jedis jedis) {
        jedis.zadd(ZSET_KEY, 0, "a");
        jedis.zadd(ZSET_KEY, 1, "b");
        jedis.zadd(ZSET_KEY, 2, "c");

        assertThat(jedis.zpopmin(ZSET_KEY)).isEqualTo(new Tuple("a", 0.0));
        assertThat(jedis.zpopmin(ZSET_KEY)).isEqualTo(new Tuple("b", 1.0));
        assertThat(jedis.zpopmin(ZSET_KEY)).isEqualTo(new Tuple("c", 2.0));
    }

    @Test
    public void testZPopMinWithCount(Jedis jedis) {
        jedis.zadd(ZSET_KEY, 0, "a");
        jedis.zadd(ZSET_KEY, 1, "b");
        jedis.zadd(ZSET_KEY, 2, "c");

        List<Tuple> expected = new ArrayList<>();
        expected.add(new Tuple("a", 0.0));
        expected.add(new Tuple("b", 1.0));

        assertThat(jedis.zpopmin(ZSET_KEY, 2)).isEqualTo(expected);
    }

    @Test
    public void testZPopMinFromEmptyKey(Jedis jedis) {
        assertThat(jedis.zpopmin(ZSET_KEY)).isNull();
    }

    @Test
    public void testZPopMinWithNegativeCount(Jedis jedis) {
        jedis.set(ZSET_KEY, "foo");
        assertThatThrownBy(() -> jedis.zpopmin(ZSET_KEY, -1))
                .isInstanceOf(RuntimeException.class);

        jedis.del(ZSET_KEY);
        assertThatThrownBy(() -> jedis.zpopmin(ZSET_KEY, -2))
                .isInstanceOf(RuntimeException.class);

        jedis.zadd(ZSET_KEY, 1, "a");
        jedis.zadd(ZSET_KEY, 2, "b");
        jedis.zadd(ZSET_KEY, 3, "c");
        assertThatThrownBy(() -> jedis.zpopmin(ZSET_KEY, -3))
                .isInstanceOf(RuntimeException.class);

    }

    @Test
    public void testZPopMinFractionalScores(Jedis jedis) {
        jedis.zadd(ZSET_KEY, -0.5, "a");
        jedis.zadd(ZSET_KEY, 1.5, "b");
        assertThat(jedis.zpopmin(ZSET_KEY, 2)).containsExactly(new Tuple("a", -0.5), new Tuple("b", 1.5));
    }
}

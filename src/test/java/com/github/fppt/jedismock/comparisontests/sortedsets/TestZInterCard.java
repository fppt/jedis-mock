package com.github.fppt.jedismock.comparisontests.sortedsets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
public class TestZInterCard {

    private static final String ZSET_KEY_1 = "myzset";
    private static final String ZSET_KEY_2 = "ztmp";

    @Test
    public void testZInterCardNotExistKeyToNotExistDest(Jedis jedis) {
        assertThat(jedis.zintercard(ZSET_KEY_1)).isEqualTo(0);
        assertThat(jedis.zintercard(0, ZSET_KEY_1)).isEqualTo(0);
    }

    @Test
    public void testZInterCardWithEmptySet(Jedis jedis) {
        jedis.zadd(ZSET_KEY_1, 1, "a");
        jedis.zadd(ZSET_KEY_1, 2, "b");
        assertThat(jedis.zintercard(ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(0);
        assertThat(jedis.zintercard(0, ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(0);
    }

    @Test
    public void testZInterCardBaseInter(Jedis jedis) {
        jedis.zadd(ZSET_KEY_1, 1, "1");
        jedis.zadd(ZSET_KEY_1, 2, "2");
        jedis.zadd(ZSET_KEY_1, 3, "3");
        jedis.zadd(ZSET_KEY_2, 1, "1");
        jedis.zadd(ZSET_KEY_2, 3, "3");
        jedis.zadd(ZSET_KEY_2, 4, "4");
        assertThat(jedis.zintercard(ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(2);
        assertThat(jedis.zintercard(0, ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(2);
    }

    @Test
    public void testZInterCardWithLimits(Jedis jedis) {
        jedis.zadd(ZSET_KEY_1, 1, "1");
        jedis.zadd(ZSET_KEY_1, 2, "2");
        jedis.zadd(ZSET_KEY_1, 3, "3");
        jedis.zadd(ZSET_KEY_2, 1, "1");
        jedis.zadd(ZSET_KEY_2, 3, "3");
        jedis.zadd(ZSET_KEY_2, 4, "4");
        assertThat(jedis.zintercard(ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(2);
        assertThat(jedis.zintercard(0, ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(2);
        assertThat(jedis.zintercard(1, ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(1);
        assertThat(jedis.zintercard(10, ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(2);
    }


    @Test
    public void testZInterCardWithNegativeLimit(Jedis jedis) {
        jedis.zadd(ZSET_KEY_1, 1, "1");
        jedis.zadd(ZSET_KEY_1, 2, "2");
        jedis.zadd(ZSET_KEY_2, 1, "1");
        jedis.zadd(ZSET_KEY_2, 4, "4");
        assertThat(jedis.zintercard(ZSET_KEY_1, ZSET_KEY_2)).isEqualTo(1);
        assertThatThrownBy(() -> jedis.zintercard(-10, ZSET_KEY_1, ZSET_KEY_2))
                .isInstanceOf(RuntimeException.class);
    }
}

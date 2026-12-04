package com.github.fppt.jedismock.comparisontests.strings;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;

@KeyValueStoresComparisonTest
public class TestMGet {

    @Test
    public void mget(Jedis jedis) {
        jedis.set("key1", "Hello");
        jedis.set("key2", "World");
        assertThat(jedis.mget("key1", "key2", "key3")).containsExactly("Hello", "World", null);
    }


    @Test
    public void mgetWithNonText(Jedis jedis) {
        jedis.set("key1", "Hello");
        jedis.hset("key2", "field", "World");
        assertThat(jedis.mget("key1", "key2")).containsExactly("Hello", null);
    }
}

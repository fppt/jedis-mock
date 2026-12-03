package com.github.fppt.jedismock.comparisontests.lists;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

@KeyValueStoresComparisonTest
public class ListPopTest {

    @Test
    public void whenUsingListPop_ensureCheckForType(Jedis jedis) {
        String key = "pop_key";
        jedis.set(key, "notalist");
        assertThatThrownBy(() -> jedis.rpop(key))
                .isInstanceOf(JedisDataException.class)
                .hasMessageStartingWith("WRONGTYPE");
        assertThatThrownBy(() -> jedis.lpop(key))
                .isInstanceOf(JedisDataException.class)
                .hasMessageStartingWith("WRONGTYPE");
    }
}

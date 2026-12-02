package com.github.fppt.jedismock.comparisontests.lists;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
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

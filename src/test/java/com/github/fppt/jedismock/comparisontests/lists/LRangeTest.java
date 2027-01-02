package com.github.fppt.jedismock.comparisontests.lists;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;

@KeyValueStoresComparisonTest
public class LRangeTest {

    @Test
    public void whenUsingLRange_checkOutOfRangeNegativeEndIndex(Jedis jedis) {
        String key = "lrange_key";
        jedis.lpush(key, "1", "2", "3");

        assertThat(jedis.lrange(key, 0, -5)).isEmpty();
    }
}

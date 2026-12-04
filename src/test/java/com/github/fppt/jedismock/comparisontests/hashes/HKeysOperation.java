package com.github.fppt.jedismock.comparisontests.hashes;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@KeyValueStoresComparisonTest
public class HKeysOperation {

    @Test
    void hkeysUnknownKey(Jedis jedis) {
        Set<String> res = jedis.hkeys("foo");
        assertThat(res).isEmpty();
    }

    @Test
    void hvalsUnknownKey(Jedis jedis) {
        List<String> res = jedis.hvals("foo");
        assertThat(res).isEmpty();
    }

    @Test
    void hlenUnknownKey(Jedis jedis) {
        long hlen = jedis.hlen("foo");
        assertThat(hlen).isEqualTo(0);
    }

    @Test
    void hGetAllUnknownKey(Jedis jedis) {
        Map<String, String> result = jedis.hgetAll("foo");
        assertThat(result).isEmpty();
    }
}

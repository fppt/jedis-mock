package com.github.fppt.jedismock.comparisontests.sortedsets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.ZRangeParams;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static redis.clients.jedis.params.ZRangeParams.zrangeByLexParams;

@ComparisonTest(source = KeyValueStore.class)
public class TestZRangeWithByLexArg {

    private final String key = "mykey";

    @BeforeEach
    public void setUp(Jedis jedis) {
        Map<String, Double> members = new HashMap<>();
        members.put("bbb", 0d);
        members.put("ddd", 0d);
        members.put("ccc", 0d);
        members.put("aaa", 0d);
        long result = jedis.zadd(key, members);
        assertThat(result).isEqualTo(4L);
    }

    @Test
    public void zrangebylexNonExistingKey(Jedis jedis) {
        assertThat(jedis.zrange("nosuchkey", zrangeByLexParams("-", "+"))).isEmpty();
    }

    @Test
    public void zrangebylexKeysCorrectOrderUnbounded(Jedis jedis) {
        List<String> results = jedis.zrange(key, ZRangeParams.zrangeByLexParams("-", "+"));
        assertThat(results).containsExactly("aaa", "bbb", "ccc", "ddd");
    }

    @Test
    void zrangebylexKeysCorrectOrderBounded(Jedis jedis) {
        List<String> results = jedis.zrange(key, ZRangeParams.zrangeByLexParams("[bbb", "(ddd"));
        assertThat(results).containsExactly("bbb", "ccc");
    }

    @Test
    public void zrevrangebylexKeysCorrectOrderUnbounded(Jedis jedis) {
        List<String> results = jedis.zrange(key, ZRangeParams.zrangeByLexParams("+", "-").rev());
        assertThat(results).containsExactly("ddd", "ccc", "bbb", "aaa");
    }

    @Test
    void zrevrangebylexKeysCorrectOrderBounded(Jedis jedis) {
        List<String> results = jedis.zrange(key, ZRangeParams.zrangeByLexParams("[ddd", "(bbb").rev());
        assertThat(results).containsExactly("ddd", "ccc");
    }

    @Test
    public void zrangebylexKeysThrowsOnIncorrectParameters(Jedis jedis) {
        assertThatThrownBy(() -> jedis.zrange(key, zrangeByLexParams("b", "[d")))
                .isInstanceOf(JedisDataException.class);
        assertThatThrownBy(() -> jedis.zrange(key, zrangeByLexParams("b", "[d").rev()))
                .isInstanceOf(JedisDataException.class);
        assertThatThrownBy(() -> jedis.zrange(key, zrangeByLexParams("[b", "d")))
                .isInstanceOf(JedisDataException.class);
        assertThatThrownBy(() -> jedis.zrange(key, zrangeByLexParams("[b", "d").rev()))
                .isInstanceOf(JedisDataException.class);
    }
}

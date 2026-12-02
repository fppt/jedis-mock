package com.github.fppt.jedismock.comparisontests.sortedsets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
public class TestZRangeByLex {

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
    void zrangebylexNonExistingKey(Jedis jedis) {
        assertThat(jedis.zrangeByLex("nosuchkey", "-", "+")).isEmpty();
        assertThat(jedis.zrevrangeByLex("nosuchkey", "+", "-")).isEmpty();
    }

    @Test
    void unsignedComparison(Jedis jedis) {
        byte[] key = "f".getBytes();
        byte[] v1 = new byte[]{0x7F};
        byte[] v2 = new byte[]{(byte) 0x80};
        jedis.zadd(key, 0.0, v1);
        jedis.zadd(key, 0.0, v2);
        List<byte[]> result = jedis.zrangeByLex(key, "-".getBytes(), "+".getBytes());
        assertThat(result).containsExactly(v1, v2);
    }

    @Test
    public void zrangebylexKeysCorrectOrderUnbounded(Jedis jedis) {
        List<String> results = jedis.zrangeByLex(key, "-", "+");
        assertThat(results).containsExactly("aaa", "bbb", "ccc", "ddd");
    }

    @Test
    void zrangebylexKeysCorrectOrderBounded(Jedis jedis) {
        List<String> results = jedis.zrangeByLex(key, "[bbb", "(ddd");
        assertThat(results).containsExactly("bbb", "ccc");
    }

    @Test
    public void zrevrangebylexKeysCorrectOrderUnbounded(Jedis jedis) {
        List<String> results = jedis.zrevrangeByLex(key, "+", "-");
        assertThat(results).containsExactly("ddd", "ccc", "bbb", "aaa");
    }

    @Test
    void zrevrangebylexKeysCorrectOrderBounded(Jedis jedis) {
        List<String> results = jedis.zrevrangeByLex(key, "[ddd", "(bbb");
        assertThat(results).containsExactly("ddd", "ccc");
    }


    @Test
    public void zrangebylexKeysThrowsOnIncorrectParameters(Jedis jedis) {
        assertThatThrownBy(() -> jedis.zrangeByLex(key, "b", "[d"))
                .isInstanceOf(JedisDataException.class);
        assertThatThrownBy(() -> jedis.zrevrangeByLex(key, "b", "[d"))
                .isInstanceOf(JedisDataException.class);
        assertThatThrownBy(() -> jedis.zrangeByLex(key, "[b", "d"))
                .isInstanceOf(JedisDataException.class);
        assertThatThrownBy(() -> jedis.zrevrangeByLex(key, "[b", "d"))
                .isInstanceOf(JedisDataException.class);
    }

    @Test
    public void zrangebylexLimit(Jedis jedis) {
        assertThat(jedis.zrangeByLex(key, "[a", "(c", 0, 1)).containsExactly("aaa");
    }

    @Test
    public void zrevrangebylexLimit(Jedis jedis) {
        assertThat(jedis.zrevrangeByLex(key, "(c", "[a", 0, 1)).containsExactly("bbb");
    }

    @Test
    public void zrangebylexNegativeLimit(Jedis jedis) {
        assertThat(jedis.zrangeByLex(key, "[a", "(c", 0, -1)).containsExactly("aaa", "bbb");
    }
}

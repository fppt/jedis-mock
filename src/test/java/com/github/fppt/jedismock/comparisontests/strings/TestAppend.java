package com.github.fppt.jedismock.comparisontests.strings;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;

@ComparisonTest(source = KeyValueStore.class)
public class TestAppend {

    @Test
    public void testAppendEmpty(Jedis jedis) {
        jedis.append("foo", "bar");
        assertThat(jedis.get("foo")).isEqualTo("bar");
    }

    @Test
    public void testAppendNonEmpty(Jedis jedis) {
        jedis.set("baz", "foo");
        jedis.append("baz", "bar");
        assertThat(jedis.get("baz")).isEqualTo("foobar");
    }

    @Test
    public void testAppendBinary(Jedis jedis) {
        jedis.set("baz".getBytes(), new byte[]{(byte) 0x01, (byte) 0x02});
        jedis.append("baz".getBytes(), new byte[]{(byte) 0x03, (byte) 0x04});
        assertThat(jedis.get("baz".getBytes())).containsExactly((byte) 0x01, (byte) 0x02, (byte) 0x03, (byte) 0x04);
    }

    @Test
    public void appendToExistingKeyDoesNotClearTtl(Jedis jedis) {
        String key = "mykey";
        jedis.set(key, "foo");
        jedis.expire(key, 100L);

        jedis.append(key, "bar");

        assertThat(jedis.ttl(key)).isGreaterThan(0);
    }
}

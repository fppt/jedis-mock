package com.github.fppt.jedismock.comparisontests.keys;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;

@ComparisonTest(source = KeyValueStore.class)
public class CopyTests {
    private final String srcKey = "first";
    private final String dstKey = "second";
    private final int dstDb = 11;
    private final String val = "abracadabra";

    @Test
    public void successfulCopySameDb(Jedis jedis) {
        jedis.setex(srcKey, 100, val);
        assertThat(jedis.copy(srcKey, dstKey, false)).isTrue();
        assertThat(jedis.get(dstKey)).isEqualTo(val);
        long expireTime = jedis.pexpireTime(srcKey);
        assertThat(jedis.pexpireTime(dstKey)).isEqualTo(expireTime);
    }

    @Test
    public void successfulCopyDifferentDb(Jedis jedis) {
        jedis.setex(srcKey, 100, val);
        assertThat(jedis.copy(srcKey, dstKey, dstDb, false)).isTrue();
        long expireTime = jedis.pexpireTime(srcKey);
        jedis.select(dstDb);
        assertThat(jedis.get(dstKey)).isEqualTo(val);
        assertThat(jedis.pexpireTime(dstKey)).isEqualTo(expireTime);
    }

    @Test
    public void copyOfNonExistent(Jedis jedis) {
        assertThat(jedis.copy("nonexistent", dstKey, dstDb, false)).isFalse();
    }

    @Test
    public void unsuccessfulCopy(Jedis jedis) {
        jedis.set(srcKey, val);
        jedis.set(dstKey, "oldValue");
        assertThat(jedis.copy(srcKey, dstKey, false)).isFalse();
        assertThat(jedis.get(dstKey)).isEqualTo("oldValue");
    }

    @Test
    public void copyWithReplace(Jedis jedis) {
        jedis.set(srcKey, val);
        jedis.set(dstKey, "oldValue");
        assertThat(jedis.copy(srcKey, dstKey, true)).isTrue();
        assertThat(jedis.get(dstKey)).isEqualTo(val);
    }

    @Test
    public void copyDoesNotCreateAnExpireIfItDoesNotExist(Jedis jedis) {
        jedis.set("mykey", "foobar");
        assertThat(jedis.ttl("mykey")).isEqualTo(-1);
        jedis.copy("mykey", "mynewkey", true);
        assertThat(jedis.ttl("mynewkey")).isEqualTo(-1);
        assertThat(jedis.get("mynewkey")).isEqualTo("foobar");
    }
}

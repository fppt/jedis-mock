package com.github.fppt.jedismock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.io.IOException;
import java.net.InetAddress;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestSeededSampling {

    private RedisServer server;

    @BeforeEach
    void startServer() throws IOException {
        server = RedisServer.newRedisServer(0, InetAddress.getLoopbackAddress());
        server.start();
    }

    @AfterEach
    void stopServer() throws IOException {
        server.stop();
    }

    @Test
    void rejectsRepeatCountTooLargeForMockReply() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.sadd("members", "a");
            assertThatThrownBy(() -> jedis.srandmember("members", Integer.MIN_VALUE))
                    .isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("out of range");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void spopUsesTheInjectedGeneratorAndRemovesTheSelectedMember(boolean withCount) {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            Set<String> members = Set.of("a", "b", "c");
            jedis.sadd("first", "a", "b", "c");
            jedis.sadd("last", "a", "b", "c");

            server.setRandom(new Random() {
                @Override
                public int nextInt(int bound) {
                    return 0;
                }
            });
            String first = popOne(jedis, "first", withCount);

            server.setRandom(new Random() {
                @Override
                public int nextInt(int bound) {
                    return bound - 1;
                }
            });
            String last = popOne(jedis, "last", withCount);

            assertThat(first).isIn(members);
            assertThat(last).isIn(members).isNotEqualTo(first);
            assertThat(jedis.smembers("first")).hasSize(2).isSubsetOf(members).doesNotContain(first);
            assertThat(jedis.smembers("last")).hasSize(2).isSubsetOf(members).doesNotContain(last);
        }
    }

    @Test
    void replaysSRandMemberAfterResettingTheServerSeed() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.sadd("members", "a", "b", "c", "d", "e");

            server.setRandom(new Random(42L));
            List<String> distinct = jedis.srandmember("members", 4);
            List<String> repeated = jedis.srandmember("members", -20);
            assertThat(distinct).hasSize(4);
            assertThat(repeated).hasSize(20);

            server.setRandom(new Random(42L));
            assertThat(jedis.srandmember("members", 4)).containsExactlyElementsOf(distinct);
            assertThat(jedis.srandmember("members", -20)).containsExactlyElementsOf(repeated);
        }
    }

    private static String popOne(Jedis jedis, String key, boolean withCount) {
        if (!withCount) {
            return jedis.spop(key);
        }
        Set<String> popped = jedis.spop(key, 1);
        assertThat(popped).hasSize(1);
        return popped.iterator().next();
    }
}

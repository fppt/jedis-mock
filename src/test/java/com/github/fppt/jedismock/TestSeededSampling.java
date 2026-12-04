package com.github.fppt.jedismock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisDataException;

import java.io.IOException;
import java.net.InetAddress;
import java.util.List;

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
    void rejectsInvalidSRandMemberCounts() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.sadd("members", "a", "b", "c");

            assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SRANDMEMBER, "members", "abc"))
                    .isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("out of range");
            assertThatThrownBy(() -> jedis.srandmember("members", Integer.MIN_VALUE))
                    .isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("out of range");
        }
    }

    @Test
    void replaysSRandMemberAfterResettingTheServerSeed() {
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.sadd("members", "a", "b", "c", "d", "e");

            server.setRandomSeed(42L);
            List<String> distinct = jedis.srandmember("members", 4);
            List<String> repeated = jedis.srandmember("members", -20);
            assertThat(distinct).hasSize(4);
            assertThat(repeated).hasSize(20);

            server.setRandomSeed(42L);
            assertThat(jedis.srandmember("members", 4)).containsExactlyElementsOf(distinct);
            assertThat(jedis.srandmember("members", -20)).containsExactlyElementsOf(repeated);
        }
    }
}

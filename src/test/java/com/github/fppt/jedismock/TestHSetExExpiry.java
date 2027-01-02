package com.github.fppt.jedismock;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;

class TestHSetExExpiry {
    @ParameterizedTest
    @CsvSource({"EXAT, 1", "PXAT, 1000"})
    void expiresFieldsWithAnAbsoluteDeadlineOneMillisecondInThePast(String option, String deadline) throws IOException {
        RedisServer server = RedisServer.newRedisServer(0, InetAddress.getLoopbackAddress());
        server.setClock(Clock.fixed(Instant.ofEpochMilli(1001), ZoneOffset.UTC));
        server.start();
        try (Jedis jedis = new Jedis(server.getHost(), server.getBindPort())) {
            jedis.hset("hash", "field", "before");

            assertThat(jedis.sendCommand(Protocol.Command.HSETEX,
                    "hash", option, deadline, "FIELDS", "1", "field", "after")).isEqualTo(1L);
            assertThat(jedis.hexists("hash", "field")).isFalse();
        } finally {
            server.stop();
        }
    }
}

package com.github.fppt.jedismock;

import com.github.fppt.jedismock.comparisontests.notifications.NotificationCollector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRandomCommands {
    private RedisServer server;
    private Jedis jedis;

    @BeforeEach
    void startServer() throws IOException {
        server = RedisServer.newRedisServer(0, InetAddress.getLoopbackAddress());
        server.setClock(Clock.fixed(Instant.ofEpochSecond(1), ZoneOffset.UTC));
        server.start();
        jedis = new Jedis(server.getHost(), server.getBindPort());
    }

    @AfterEach
    void stopServer() throws IOException {
        jedis.close();
        server.stop();
    }

    @Test
    void skipsExpiredHashFields() {
        jedis.hset("hash", Map.of("a", "one", "b", "two"));
        jedis.hpexpire("hash", 100, "b");
        advanceClock();

        assertThat(jedis.hrandfield("hash", -3)).containsExactly("a", "a", "a");
    }

    @Test
    void skipsExpiredKeysAndHashesWithNoLiveFields() {
        jedis.set("live", "value");
        jedis.psetex("expired", 100, "value");
        jedis.hset("expired-hash", "field", "value");
        jedis.hpexpire("expired-hash", 100, "field");
        advanceClock();

        assertThat(jedis.randomKey()).isEqualTo("live");
        jedis.del("live");
        assertThat(jedis.randomKey()).isNull();
    }

    @Test
    void randomKeyExpiresTheOnlyKeyAndPublishesTheEventOnce() throws Exception {
        HostAndPort address = new HostAndPort(server.getHost(), server.getBindPort());
        try (NotificationCollector events = NotificationCollector.collectorFor(jedis, address, "Ex")) {
            jedis.psetex("expired", 100, "value");
            advanceClock();

            assertThat(jedis.randomKey()).isNull();
            assertThat(events.next(1)).containsExactly("__keyevent@0__:expired -> expired");
            assertThat(jedis.randomKey()).isNull();
            events.assertNoFurtherNotifications();
        }
    }

    @Test
    void rejectsRepeatCountsThatCannotFitInAReplyWithAttributes() {
        jedis.hset("hash", "field", "value");
        jedis.zadd("sorted", 1.0, "member");
        long count = -(Integer.MAX_VALUE / 2L + 1);
        server.setRandomSupplier(() -> {
            throw new AssertionError("An oversized reply should be rejected before sampling");
        });

        assertThatThrownBy(() -> jedis.hrandfieldWithValues("hash", count))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("out of range");
        assertThatThrownBy(() -> jedis.zrandmemberWithScores("sorted", count))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("out of range");
    }

    @Test
    void replaysAllThreeCommandsWithTheServerSeed() {
        jedis.hset("hash", Map.of("a", "one", "b", "two"));
        jedis.zadd("sorted", Map.of("x", 1.0, "y", 2.0));
        jedis.set("string", "value");
        long seed = 42L;

        server.setRandom(new Random(seed));
        var fields = jedis.hrandfieldWithValues("hash", -5);
        var members = jedis.zrandmemberWithScores("sorted", -5);
        String key = jedis.randomKey();

        server.setRandom(new Random(seed));
        assertThat(jedis.hrandfieldWithValues("hash", -5)).containsExactlyElementsOf(fields);
        assertThat(jedis.zrandmemberWithScores("sorted", -5)).containsExactlyElementsOf(members);
        assertThat(jedis.randomKey()).isEqualTo(key);
    }

    private void advanceClock() {
        server.setClock(Clock.offset(server.getClock(), Duration.ofSeconds(2)));
    }
}

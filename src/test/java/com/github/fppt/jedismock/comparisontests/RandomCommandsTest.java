package com.github.fppt.jedismock.comparisontests;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.resps.Tuple;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@KeyValueStoresComparisonTest
class RandomCommandsTest {
    @Test
    void returnsNullForMissingCollections(Jedis jedis) {
        assertThat(jedis.hrandfield("missing")).isNull();
        assertThat(jedis.zrandmember("missing")).isNull();
    }

    @ParameterizedTest
    @ValueSource(longs = {-2, 0, 2})
    void returnsEmptyArraysForMissingCollections(long count, Jedis jedis) {
        assertThat(jedis.hrandfield("missing", count)).isEmpty();
        assertThat(jedis.hrandfieldWithValues("missing", count)).isEmpty();
        assertThat(jedis.zrandmember("missing", count)).isEmpty();
        assertThat(jedis.zrandmemberWithScores("missing", count)).isEmpty();
    }

    @Test
    void returnsTheOnlyEntryFromSingletonCollections(Jedis jedis) {
        jedis.hset("hash", "a", "one");
        jedis.zadd("sorted", 1.5, "a");

        assertThat(jedis.hrandfield("hash")).isEqualTo("a");
        assertThat(jedis.hrandfield("hash", 2)).containsExactly("a");
        assertThat(jedis.zrandmember("sorted")).isEqualTo("a");
        assertThat(jedis.zrandmember("sorted", 2)).containsExactly("a");
    }

    @Test
    void returnsNoEntriesForZeroCount(Jedis jedis) {
        jedis.hset("hash", "a", "one");
        jedis.zadd("sorted", 1.5, "a");

        assertThat(jedis.hrandfieldWithValues("hash", 0)).isEmpty();
        assertThat(jedis.zrandmemberWithScores("sorted", 0)).isEmpty();
    }

    @RepeatedTest(24)
    void positiveCountsReturnDistinctEntries(Jedis jedis) {
        jedis.hset("hash", Map.of("a", "one", "b", "two", "c", "three"));
        jedis.zadd("sorted", Map.of("a", 1.5, "b", 2.0, "c", 3.0));

        assertThat(jedis.hrandfield("hash", 2)).hasSize(2).doesNotHaveDuplicates()
                .allSatisfy(field -> assertThat(field).isIn("a", "b", "c"));
        assertThat(jedis.zrandmember("sorted", 2)).hasSize(2).doesNotHaveDuplicates()
                .allSatisfy(member -> assertThat(member).isIn("a", "b", "c"));
    }

    @Test
    void countsAboveCollectionSizeReturnAllEntriesWithTheirAttributes(Jedis jedis) {
        Map<String, String> fields = Map.of("a", "one", "b", "two");
        jedis.hset("hash", fields);
        jedis.zadd("sorted", Map.of("a", 1.5, "b", Double.POSITIVE_INFINITY));

        assertThat(jedis.hrandfield("hash", Long.MAX_VALUE)).containsExactlyInAnyOrder("a", "b");
        assertThat(jedis.hrandfieldWithValues("hash", 3)).containsExactlyInAnyOrderElementsOf(fields.entrySet());
        assertThat(jedis.zrandmemberWithScores("sorted", 3))
                .containsExactlyInAnyOrder(new Tuple("a", 1.5), new Tuple("b", Double.POSITIVE_INFINITY));
    }

    @Test
    void negativeCountsCanReturnMoreEntriesThanTheCollectionSize(Jedis jedis) {
        Map<String, String> fields = Map.of("a", "one", "b", "two", "c", "three");
        jedis.hset("hash", fields);
        jedis.zadd("sorted", Map.of("a", 1.5, "b", 2.0, "c", 3.0));

        assertThat(jedis.hrandfieldWithValues("hash", -4)).hasSize(4).allMatch(fields.entrySet()::contains);
        assertThat(jedis.zrandmemberWithScores("sorted", -4)).hasSize(4)
                .allSatisfy(tuple -> assertThat(tuple).isIn(
                        new Tuple("a", 1.5), new Tuple("b", 2.0), new Tuple("c", 3.0)));
    }

    @ParameterizedTest
    @CsvSource({"HRANDFIELD, WITHVALUES", "ZRANDMEMBER, WITHSCORES"})
    void rejectsInvalidArguments(Protocol.Command command, String option, Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(command, "missing", "abc"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("not an integer");
        assertThatThrownBy(() -> jedis.sendCommand(command, "missing", "1", "UNKNOWN"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("syntax error");
        assertThatThrownBy(() -> jedis.sendCommand(command, "missing", "1", option, "extra"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("syntax error");
        assertThatThrownBy(() -> jedis.sendCommand(command, "missing", Long.toString(Long.MIN_VALUE)))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("out of range");
        assertThatThrownBy(() -> jedis.sendCommand(command, "missing", Long.toString(Long.MAX_VALUE), option))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("out of range");
    }

    @ParameterizedTest
    @EnumSource(value = Protocol.Command.class, names = {"HRANDFIELD", "ZRANDMEMBER", "SPOP", "SRANDMEMBER"})
    void rejectsWrongTypesEvenForZeroCount(Protocol.Command command, Jedis jedis) {
        jedis.set("string", "value");
        assertThatThrownBy(() -> jedis.sendCommand(command, "string"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("WRONGTYPE");
        assertThatThrownBy(() -> jedis.sendCommand(command, "string", "0"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("WRONGTYPE");
    }

    @Test
    void picksKeysFromTheSelectedDatabase(Jedis jedis) {
        jedis.set("other-database", "value");
        jedis.select(1);

        assertThat(jedis.randomKey()).isNull();
        jedis.set("only-key", "value");
        assertThat(jedis.randomKey()).isEqualTo("only-key");
        jedis.del("only-key");
        assertThat(jedis.randomKey()).isNull();
    }

    @Test
    void rejectsArgumentsToRandomKey(Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.RANDOMKEY, "unexpected"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("wrong number of arguments");
    }
}

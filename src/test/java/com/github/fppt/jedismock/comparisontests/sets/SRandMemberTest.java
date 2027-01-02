package com.github.fppt.jedismock.comparisontests.sets;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisDataException;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.LIST;

@KeyValueStoresComparisonTest
public class SRandMemberTest {

    @Test
    void randMemberReturnsARandomElementOfTheSet(Jedis jedis) {
        Collection<String> set = Arrays.asList("a", "b", "c");
        jedis.sadd("foo", set.toArray(new String[0]));
        Set<String> usedElements = new HashSet<>();
        for (int i = 0; i < 5000; i++) {
            String member = jedis.srandmember("foo");
            assertThat(set).contains(member);
            usedElements.add(member);
        }
        assertThat(usedElements).containsExactlyElementsOf(set);
    }

    @Test
    void randMemberReturnsOnlyElementOfTheSet(Jedis jedis) {
        Set<String> set = Collections.singleton("d");
        jedis.sadd("foo", set.toArray(new String[0]));
        for (int i = 0; i < 100; i++) {
            assertThat(jedis.srandmember("foo")).isEqualTo("d");
        }
    }

    @Test
    void randMemberReturnsNullForAnEmptySet(Jedis jedis) {
        for (int i = 0; i < 100; i++) {
            assertThat(jedis.srandmember("foo")).isNull();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {-3, -2, -1, 0, 1, 2, 3})
    void randMemberOverNonExistentMustReturnEmptyList(int count, Jedis jedis) {
        assertThat(jedis.srandmember("foo", count)).isEmpty();
    }

    @RepeatedTest(24)
    void randMemberReturnsDistinctElements(Jedis jedis) {
        jedis.sadd("foo", "a", "b", "c");

        assertThat(jedis.srandmember("foo", 2)).hasSize(2).doesNotHaveDuplicates()
                .allSatisfy(member -> assertThat(member).isIn("a", "b", "c"));
    }

    @Test
    void randMemberReturnsAllElements(Jedis jedis) {
        Collection<String> set = Arrays.asList("a", "b", "c", "d", "e");
        jedis.sadd("foo", set.toArray(new String[0]));
        List<String> members = jedis.srandmember("foo", 10);
        assertThat(members).containsExactlyInAnyOrderElementsOf(set);
    }

    @Test
    void randMemberReturnsNoElements(Jedis jedis) {
        Collection<String> set = Arrays.asList("a", "b", "c", "d", "e");
        jedis.sadd("foo", set.toArray(new String[0]));
        List<String> members = jedis.srandmember("foo", 0);
        assertThat(members).isEmpty();
    }

    @Test
    void randMemberReturnsRepeatedElements(Jedis jedis) {
        Collection<String> set = Arrays.asList("a", "b", "c");
        jedis.sadd("foo", set.toArray(new String[0]));
        List<String> members = jedis.srandmember("foo", -4);
        assertThat(members).hasSize(4);
        assertThat(set).containsAll(members);
    }

    @Test
    void randMemberReturnOneElementAsSingletonList(Jedis jedis) {
        jedis.sadd("key", "a");
        assertThat(jedis.srandmember("key", 1)).containsExactly("a");
        assertThat(jedis.srandmember("key", 0)).isEmpty();
        assertThat(jedis.srandmember("key", -1)).containsExactly("a");
    }

    @ParameterizedTest
    @ValueSource(strings = {"abc", "" + Long.MIN_VALUE})
    void rejectsInvalidCounts(String count, Jedis jedis) {
        jedis.sadd("members", "a");
        for (String key : List.of("members", "missing")) {
            assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SRANDMEMBER, key, count))
                    .isInstanceOf(JedisDataException.class).hasMessageContaining("out of range");
        }
    }

    @Test
    void rejectsExtraArguments(Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SRANDMEMBER, "missing", "1", "extra"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("syntax error");
    }

    @Test
    void capsLargePositiveCountAtSetSize(Jedis jedis) {
        jedis.sadd("members", "a", "b", "c");
        assertThat(jedis.sendCommand(Protocol.Command.SRANDMEMBER, "members", Long.toString(Long.MAX_VALUE)))
                .asInstanceOf(LIST).hasSize(3);
    }
}

package com.github.fppt.jedismock.comparisontests.sets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonArguments;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import redis.clients.jedis.Jedis;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@ComparisonTest(source = KeyValueStore.class)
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
    @ComparisonArguments(1)
    @ValueSource(ints = {-3, -2, -1, 0, 1, 2, 3})
    void randMemberOverNonExistentMustReturnEmptyList(int count, Jedis jedis) {
        assertThat(jedis.srandmember("foo", count)).isEmpty();
    }

    @Test
    void randMemberReturnsDistinctElements(Jedis jedis) {
        Collection<String> set = Arrays.asList("a", "b", "c", "d", "e");
        jedis.sadd("foo", set.toArray(new String[0]));
        for (int i = 0; i < 1000; i++) {
            List<String> members = jedis.srandmember("foo", 3);
            assertThat(set).containsAll(members);
            assertThat(new HashSet<>(members)).hasSize(3);
        }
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
        List<String> members = jedis.srandmember("foo", -100);
        assertThat(members).hasSize(100);
        assertThat(set).containsAll(members);
    }

    @Test
    void randMemberReturnOneElementAsSingletonList(Jedis jedis) {
        jedis.sadd("key", "a");
        assertThat(jedis.srandmember("key", 1)).containsExactly("a");
        assertThat(jedis.srandmember("key", 0)).isEmpty();
        assertThat(jedis.srandmember("key", -1)).containsExactly("a");
    }
}

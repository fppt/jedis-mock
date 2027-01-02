package com.github.fppt.jedismock.comparisontests.sets;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisDataException;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.LIST;

@KeyValueStoresComparisonTest
public class SetOperationsTest {
    private static final String ABOVE_LONG_MAX = "9223372036854775808";

    @Test
    public void whenAddingToASet_EnsureTheSetIsUpdated(Jedis jedis) {
        String key = "my-set-key";
        Set<String> mySet = new HashSet<>(Arrays.asList("a", "b", "c", "d"));

        //Add everything from the set
        mySet.forEach(value -> jedis.sadd(key, value));

        //Get it all back
        assertThat(jedis.smembers(key)).isEqualTo(mySet);
    }

    @Test
    public void whenDuplicateValuesAddedToSet_ReturnsAddedValuesCountOnly(Jedis jedis) {
        String key = "my-set-key-sadd";
        assertThat(jedis.sadd(key, "A", "B", "C", "B")).isEqualTo(3);
        assertThat(jedis.sadd(key, "A", "C", "E", "B")).isEqualTo(1);
    }

    @Test
    public void whenAddingToASet_ensureCountIsUpdated(Jedis jedis) {
        String key = "my-counted-set-key";
        Set<String> mySet = new HashSet<>(Arrays.asList("d", "e", "f"));

        //Add everything from the set
        mySet.forEach(value -> jedis.sadd(key, value));

        //Get it all back
        assertThat(jedis.scard(key)).isEqualTo(mySet.size());
    }

    @Test
    public void whenCalledForNonExistentSet_ensureScardReturnsZero(Jedis jedis) {
        String key = "non-existent";
        assertThat(jedis.scard(key)).isEqualTo(0);
    }

    @Test
    public void whenRemovingFromASet_EnsureTheSetIsUpdated(Jedis jedis) {
        String key = "my-set-key";
        Set<String> mySet = new HashSet<>(Arrays.asList("a", "b", "c", "d"));

        //Add everything from the set
        mySet.forEach(value -> jedis.sadd(key, value));

        // Remove an element
        mySet.remove("c");
        mySet.remove("d");
        mySet.remove("f");
        long removed = jedis.srem(key, "c", "d", "f");

        //Get it all back
        assertThat(jedis.smembers(key)).isEqualTo(mySet);
        assertThat(removed).isEqualTo(2);
    }

    @Test
    public void whenPoppingFromASet_EnsureTheSetIsUpdated(Jedis jedis) {
        String key = "my-set-key-spop";
        Set<String> mySet = new HashSet<>(Arrays.asList("a", "b", "c", "d"));

        //Add everything from the set
        mySet.forEach(value -> jedis.sadd(key, value));

        String poppedValue;
        do {
            poppedValue = jedis.spop(key);
            if (poppedValue != null) {
                assertThat(mySet).contains(poppedValue);
            }
        } while (poppedValue != null);
    }

    @Test
    public void popsTwoMembersAndKeepsTheRest(Jedis jedis) {
        String key = "my-set-key-spop";
        Set<String> original = Set.of("a", "b", "c");
        jedis.sadd(key, original.toArray(String[]::new));

        Set<String> popped = jedis.spop(key, 2);

        assertThat(popped).hasSize(2).isSubsetOf(original);
        assertThat(jedis.smembers(key)).hasSize(1).isSubsetOf(original).doesNotContainAnyElementsOf(popped);
    }

    @ParameterizedTest
    @ValueSource(strings = {"abc", "-1", ABOVE_LONG_MAX})
    void rejectsInvalidPopCounts(String count, Jedis jedis) {
        jedis.sadd("members", "a");
        for (String key : Set.of("members", "missing")) {
            assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SPOP, key, count))
                    .isInstanceOf(JedisDataException.class).hasMessageContaining("out of range, must be positive");
        }
        assertThat(jedis.smembers("members")).containsExactly("a");
    }

    @Test
    void rejectsExtraPopArguments(Jedis jedis) {
        jedis.sadd("members", "a");
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.SPOP, "members", "1", "extra"))
                .isInstanceOf(JedisDataException.class).hasMessageContaining("syntax error");
        assertThat(jedis.smembers("members")).containsExactly("a");
    }

    @Test
    void capsLargePositivePopCountAtSetSize(Jedis jedis) {
        jedis.sadd("members", "a", "b", "c");
        assertThat(jedis.sendCommand(Protocol.Command.SPOP, "members", Long.toString(Long.MAX_VALUE)))
                .asInstanceOf(LIST).hasSize(3);
        assertThat(jedis.exists("members")).isFalse();
    }

    @Test
    public void poppingZeroAndOneKey(Jedis jedis) {
        String key = "key-pop";
        jedis.sadd(key, "a");
        assertThat(jedis.spop(key, 0)).isEmpty();
        assertThat(jedis.smembers(key)).containsExactly("a");
        assertThat(jedis.spop(key, 1)).containsExactly("a");
        assertThat(jedis.exists(key)).isFalse();
    }

    @Test
    public void poppingNonExistentSet(Jedis jedis) {
        String key = "non-existent";
        assertThat(jedis.spop(key, 1)).isEmpty();
        assertThat(jedis.spop(key)).isNull();
    }

    @Test
    public void ensureSismemberReturnsCorrectValues(Jedis jedis) {
        String key = "my-set-key-sismember";
        jedis.sadd(key, "A", "B");
        assertThat(jedis.sismember(key, "A")).isTrue();
        assertThat(jedis.sismember(key, "C")).isFalse();
        assertThat(jedis.sismember(key + "-nonexistent", "A")).isFalse();
    }


    @Test
    public void testFailingGetOperation(Jedis jedis) {
        jedis.sadd("my-set-key", "a", "b", "c", "d");
        assertThatThrownBy(() -> jedis.get("my-set-key"))
                .isInstanceOf(JedisDataException.class)
                .hasMessageStartingWith("WRONGTYPE");
    }

    @Test
    public void testSaddNonUTF8binary(Jedis jedis) {
        byte[] msg = new byte[]{(byte) 0xbe};
        jedis.sadd("foo".getBytes(), msg);
        byte[] newMsg = jedis.spop("foo".getBytes());
        assertThat(newMsg).containsExactlyInAnyOrder(msg);
    }

    @Test
    public void testSMoveExistingElement(Jedis jedis) {
        jedis.sadd("myset", "one", "two");
        jedis.sadd("myotherset", "three");
        assertThat(jedis.smove("myset", "myotherset", "two")).isEqualTo(1);
        assertThat(jedis.smembers("myset")).containsExactly("one");
        assertThat(jedis.smembers("myotherset")).containsExactlyInAnyOrder("two", "three");
    }

    @Test
    public void testSMoveNonExistingElement(Jedis jedis) {
        jedis.sadd("myset", "one", "two");
        jedis.sadd("myotherset", "three");
        assertThat(jedis.smove("myset", "myotherset", "four")).isEqualTo(0);
        assertThat(jedis.smembers("myset")).containsExactlyInAnyOrder("one", "two");
        assertThat(jedis.smembers("myotherset")).containsExactly("three");
    }

    @Test
    public void saddOnExistingKeyDoesNotClearTtl(Jedis jedis) {
        String key = "myset";
        jedis.sadd(key, "a");
        jedis.expire(key, 100L);

        jedis.sadd(key, "b");

        assertThat(jedis.ttl(key)).isGreaterThan(0);
    }

    @Test
    public void testSMoveWrongTypesSrcDest(Jedis jedis) {

        String key1 = "key1";
        String key2 = "key2";
        
        jedis.set(key1, "a");
        jedis.sadd(key2, "b");

        assertThatThrownBy(() -> jedis.smove(key1, key2, "a"))
                .isInstanceOf(JedisDataException.class)
                .hasMessageStartingWith("WRONGTYPE");
        assertThatThrownBy(() -> jedis.smove(key2, key1, "a"))
                .isInstanceOf(JedisDataException.class)
                .hasMessageStartingWith("WRONGTYPE");
    }
}

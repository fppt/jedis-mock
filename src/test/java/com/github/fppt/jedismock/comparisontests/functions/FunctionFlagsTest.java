package com.github.fppt.jedismock.comparisontests.functions;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import com.github.fppt.jedismock.comparisontests.Skip;
import org.atpfivt.elara.api.ComparisonArguments;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.util.List;
import java.util.Map;

import static com.github.fppt.jedismock.comparisontests.KeyValueStore.Implementation.VALKEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
public class FunctionFlagsTest {

    @BeforeEach
    void flush(Jedis jedis) {
        jedis.flushAll();
        jedis.functionFlush();
    }

    private static String libraryWithFlags(String flags) {
        return "#!LUA name=test\n"
                + "redis.register_function{function_name='f1', callback=function(KEYS, ARGV) "
                + "return redis.call('set', 'x', '1') end, flags=" + flags + "}";
    }

    @SuppressWarnings("unchecked")
    private static List<Object> listedFlags(Jedis jedis) {
        assertThat(jedis.functionList()).hasSize(1);
        Map<String, Object> function = (Map<String, Object>) jedis.functionList().get(0).getFunctions().get(0);
        return (List<Object>) function.get("flags");
    }

    @Test
    void flagsAreListedInDefinitionOrderCaseInsensitively(Jedis jedis) {
        jedis.functionLoad(libraryWithFlags("{'allow-cross-slot-keys', 'NO-WRITES', 'allow-oom'}"));
        assertThat(listedFlags(jedis)).containsExactly("no-writes", "allow-oom", "allow-cross-slot-keys");
    }

    @Test
    void allKnownFlagsAreAccepted(Jedis jedis) {
        jedis.functionLoad(libraryWithFlags("{'no-writes', 'allow-oom', 'allow-stale', 'no-cluster', 'allow-cross-slot-keys'}"));
        assertThat(listedFlags(jedis))
                .containsExactly("no-writes", "allow-oom", "allow-stale", "no-cluster", "allow-cross-slot-keys");
    }

    @Test
    void duplicateFlagIsListedOnce(Jedis jedis) {
        jedis.functionLoad(libraryWithFlags("{'no-writes', 'no-writes'}"));
        assertThat(listedFlags(jedis)).containsExactly("no-writes");
    }

    @Test
    void emptyFlagsTableIsAccepted(Jedis jedis) {
        jedis.functionLoad(libraryWithFlags("{}"));
        assertThat(listedFlags(jedis)).isEmpty();
        assertThat(jedis.fcall("f1", List.of(), List.of())).isEqualTo("OK");
    }

    @Test
    void onlyTheArrayPartOfTheFlagsTableIsRead(Jedis jedis) {
        jedis.functionLoad(libraryWithFlags("{a='no-writes'}"));
        assertThat(listedFlags(jedis)).isEmpty();
        assertThat(jedis.fcall("f1", List.of(), List.of())).isEqualTo("OK");
    }

    @ParameterizedTest
    @ComparisonArguments(1)
    @ValueSource(strings = {"{'bogus'}", "{1}", "{true}", "{{}}", "{'no-writes', 5}"})
    void unknownFlagsAreRejected(String flags, Jedis jedis) {
        assertThatThrownBy(() -> jedis.functionLoad(libraryWithFlags(flags)))
                .as(flags)
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR Error registering functions: ERR unknown flag given");
    }

    @Test
    @Skip(value = VALKEY,
            description = "The invalid flags error names server.register_function."
                    + " The expected validation error names redis.register_function.")
    void flagsMustBeATable(Jedis jedis) {
        assertThatThrownBy(() -> jedis.functionLoad(libraryWithFlags("'no-writes'")))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR Error registering functions: ERR flags argument to redis.register_function "
                        + "must be a table representing function flags");
    }

    @Test
    @Skip(value = VALKEY,
            description = "The write is rejected with a location of @user_function:2."
                    + " The expected error location includes the function name f1.")
    void noWritesFlagMakesFunctionReadOnly(Jedis jedis) {
        jedis.functionLoad(libraryWithFlags("{'no-writes'}"));
        assertThatThrownBy(() -> jedis.fcall("f1", List.of("x"), List.of()))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR Write commands are not allowed from read-only scripts. script: f1, on @user_function:2.");
        assertThat(jedis.get("x")).isNull();
    }

    @Test
    void otherFlagsDoNotRestrictWrites(Jedis jedis) {
        jedis.functionLoad(libraryWithFlags("{'allow-oom', 'allow-stale', 'no-cluster', 'allow-cross-slot-keys'}"));
        assertThat(jedis.fcall("f1", List.of("x"), List.of())).isEqualTo("OK");
        assertThat(jedis.get("x")).isEqualTo("1");
    }
}

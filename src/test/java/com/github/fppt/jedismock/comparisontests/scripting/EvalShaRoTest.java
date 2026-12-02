package com.github.fppt.jedismock.comparisontests.scripting;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import com.github.fppt.jedismock.comparisontests.Skip;
import com.github.fppt.jedismock.operations.scripting.Script;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.exceptions.JedisNoScriptException;

import java.util.List;

import static com.github.fppt.jedismock.comparisontests.KeyValueStore.Implementation.VALKEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
class EvalShaRoTest {

    @BeforeEach
    void setUp(Jedis jedis) {
        jedis.flushAll();
        jedis.scriptFlush();
    }

    @Test
    void worksWithLowercaseAndUppercaseSha(Jedis jedis) {
        jedis.set("mykey", "myval");
        String script = "return redis.call('get', KEYS[1])";
        assertThat(jedis.eval(script, List.of("mykey"), List.of())).isEqualTo("myval");
        String sha = Script.getScriptSHA(script);
        assertThat(jedis.evalshaReadonly(sha.toLowerCase(), List.of("mykey"), List.of())).isEqualTo("myval");
        assertThat(jedis.evalshaReadonly(sha.toUpperCase(), List.of("mykey"), List.of())).isEqualTo("myval");
    }

    @Test
    void worksAfterScriptLoad(Jedis jedis) {
        String sha = jedis.scriptLoad("return 'Hello, ' .. ARGV[1] .. '!'");
        assertThat(jedis.evalshaReadonly(sha, List.of(), List.of("world"))).isEqualTo("Hello, world!");
    }

    @Test
    @Skip(value = VALKEY,
            description = "An unknown SHA returns 'NOSCRIPT No matching script.'."
                    + " The expected reply also says 'Please use EVAL.'.")
    void unknownShaGivesNoScriptError(Jedis jedis) {
        assertThatThrownBy(() -> jedis.evalshaReadonly("abc", List.of(), List.of()))
                .isInstanceOf(JedisNoScriptException.class)
                .hasMessage("NOSCRIPT No matching script. Please use EVAL.");
    }

    @Test
    @Skip(value = VALKEY,
            description = "EVALSHA_RO rejects the write and reports @user_script:1."
                    + " The expected error includes the script SHA.")
    void cannotRunWriteCommands(Jedis jedis) {
        String sha = jedis.scriptLoad("return redis.call('set', KEYS[1], 'v')");
        assertThatThrownBy(() -> jedis.evalshaReadonly(sha, List.of("x"), List.of()))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR Write commands are not allowed from read-only scripts. script: " + sha + ", on @user_script:1.");
        assertThat(jedis.get("x")).isNull();
        //The same cached script may still write through plain EVALSHA.
        assertThat(jedis.evalsha(sha, List.of("x"), List.of())).isEqualTo("OK");
        assertThat(jedis.get("x")).isEqualTo("v");
    }

    @Test
    void arityIsValidated(Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.EVALSHA_RO, "abc"))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR wrong number of arguments for 'evalsha_ro' command");
    }
}

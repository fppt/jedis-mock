package com.github.fppt.jedismock.comparisontests.scripting;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import com.github.fppt.jedismock.comparisontests.Skip;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static com.github.fppt.jedismock.comparisontests.KeyValueStore.Implementation.VALKEY;
import static java.util.Arrays.asList;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.LIST;

@ComparisonTest(source = KeyValueStore.class)
public class EvalTest {

    @Test
    void evalTest(Jedis jedis) {
        Object eval_return = jedis.eval("return 'Hello, scripting!'", 0);
        assertThat(eval_return).isInstanceOf(String.class).isEqualTo("Hello, scripting!");
    }

    @Test
    void evalParametrizedTest(Jedis jedis) {
        Object eval_return = jedis.eval("return ARGV[1]", 0, "Hello");
        assertThat(eval_return).isInstanceOf(String.class).isEqualTo("Hello");
    }

    @Test
    void evalIntTest(Jedis jedis) {
        Object eval_return = jedis.eval("return 0", 0);
        assertThat(eval_return).isInstanceOf(Long.class).isEqualTo(0L);
    }

    @Test
    void evalLongTest(Jedis jedis) {
        Object eval_return = jedis.eval("return 1.123", 0);
        assertThat(eval_return).isInstanceOf(Long.class).isEqualTo(1L);
    }

    @Test
    void evalTableOfStringsTest(Jedis jedis) {
        Object eval_return = jedis.eval("return { 'test' }", 0);
        assertThat(eval_return).isInstanceOf(ArrayList.class).isEqualTo(singletonList("test"));
    }

    @Test
    void evalTableOfLongTest(Jedis jedis) {
        Object eval_return = jedis.eval("return { 1, 2, 3 }", 0);
        assertThat(eval_return).isInstanceOf(ArrayList.class)
                .asInstanceOf(LIST).containsExactly(1L, 2L, 3L);
        assertThat(((List<?>) eval_return).get(0)).isInstanceOf(Long.class);
    }

    @Test
    void evalDeepListTest(Jedis jedis) {
        Object eval_return = jedis.eval("return { 'test', 2, {'test', 2} }", 0);
        assertThat(eval_return).isInstanceOf(ArrayList.class)
                .asInstanceOf(LIST).containsExactly("test", 2L, asList("test", 2L));
        assertThat(((List<?>) eval_return).get(0)).isInstanceOf(String.class);
        assertThat(((List<?>) eval_return).get(1)).isInstanceOf(Long.class);
        assertThat(((List<?>) eval_return).get(2)).isInstanceOf(ArrayList.class);
    }

    @Test
    void evalDictTest(Jedis jedis) {
        Object eval_return = jedis.eval("return { a = 1, 2 }", 0);
        assertThat(eval_return).isInstanceOf(ArrayList.class)
                .asInstanceOf(LIST).containsExactly(2L);
        assertThat(((List<?>) eval_return).get(0)).isInstanceOf(Long.class);
    }

    @Test
    void okFieldConversion(Jedis jedis) {
        String script = "return {ok='fine'}";
        assertThat(jedis.eval(script, 0)).isEqualTo("fine");
    }

    @Test
    void errFieldConversion(Jedis jedis) {
        String script = "return {err='bad'}";
        assertThatThrownBy(() -> jedis.eval(script, 0))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("bad");
    }

    @Test
    void statusReplyAPI(Jedis jedis) {
        String script = "return redis.status_reply('Everything is fine')";
        assertThat(jedis.eval(script, 0)).isEqualTo("Everything is fine");
    }

    @Test
    void errorReplyAPI(Jedis jedis) {
        String script = "return redis.error_reply('Something bad happened')";
        assertThatThrownBy(() -> jedis.eval(script, 0))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("Something bad happened");
    }

    @Test
    void logLevelsAPI(Jedis jedis) {
        assertThat(jedis.eval("return redis.LOG_DEBUG")).isEqualTo(0L);
        assertThat(jedis.eval("return redis.LOG_VERBOSE")).isEqualTo(1L);
        assertThat(jedis.eval("return redis.LOG_NOTICE")).isEqualTo(2L);
        assertThat(jedis.eval("return redis.LOG_WARNING")).isEqualTo(3L);
    }

    @Test
    void logAPI(Jedis jedis) {
        assertThat(jedis.eval("return redis.log(redis.LOG_DEBUG, 'Something is happening')")).isNull();
        assertThat(jedis.eval("return redis.log(redis.LOG_VERBOSE, 'Blah-blah')")).isNull();
        assertThat(jedis.eval("return redis.log(redis.LOG_NOTICE, 'Notice this')")).isNull();
        assertThat(jedis.eval("return redis.log(redis.LOG_WARNING, 'Something is wrong')")).isNull();
    }

    @Test
    void evalParametrizedReturnMultipleKeysArgsTest(Jedis jedis) {
        Object eval_return = jedis.eval(
                "return { KEYS[1], KEYS[2], ARGV[1], ARGV[2], ARGV[3] }",
                2, "key1", "key2",
                "arg1", "arg2", "arg3"
        );
        assertThat(eval_return).isInstanceOf(ArrayList.class).isEqualTo(asList("key1", "key2", "arg1", "arg2", "arg3"));
    }

    @Test
    void evalParametrizedReturnMultipleKeysArgsNumbersTest(Jedis jedis) {
        Object eval_return = jedis.eval(
                "return { KEYS[1], KEYS[2], tonumber(ARGV[1]) }",
                2, "key1", "key2",
                "1"
        );
        assertThat(eval_return).isInstanceOf(ArrayList.class).isEqualTo(asList("key1", "key2", 1L));
    }

    @Test
    void evalRedisSetTest(Jedis jedis) {
        assertThat(jedis.eval("return redis.call('SET', 'test', 'hello')", 0)).isEqualTo("OK");
        assertThat(jedis.get("test")).isEqualTo("hello");
    }

    @Test
    void evalRedisDecrTest(Jedis jedis) {
        jedis.eval("redis.call('SET', 'count', '1')", 0);
        assertThat(jedis.eval("return redis.call('DECR', 'count')", 0)).isEqualTo(0L);
    }

    @Test
    void evalRedisRecursiveTest(Jedis jedis) {
        assertThatThrownBy(() -> jedis.eval("return redis.call('EVAL', 'return { 1, 2, 3 }', '0')", 0))
                .isInstanceOf(RuntimeException.class)
                .isNotNull();
    }

    @Test
    void evalRedisReturnPcallResultsInExceptionTest(Jedis jedis) {
        assertThatThrownBy(() -> jedis.eval("return redis.pcall('RENAME','A','B')", 0))
                .isInstanceOf(JedisDataException.class)
                .isNotNull();
    }

    @Test
    void evalRedisPCallCanHandleExceptionTest(Jedis jedis) {
        assertThat(jedis.eval(
                "local reply = redis.pcall('RENAME','A','B')\n" +
                        "if reply['err'] ~= nil then\n" +
                        "  return 'Handled error from pcall'" +
                        "end\n" +
                        "return reply",
                0)).isEqualTo("Handled error from pcall");
    }

    @Test
    void evalRedisPCallDoesNotThrowTest(Jedis jedis) {
        assertThat(jedis.eval("redis.pcall('RENAME','A','B')", 0)).isNull();
    }

    @Test
    void fibonacciScript(Jedis jedis) {
        String script =
                "local a, b = 0, 1\n" +
                        "for i = 2, ARGV[1] do\n" +
                        "  local temp = a + b\n" +
                        "  a = b\n" +
                        "  b = temp\n" +
                        "  redis.call('RPUSH',KEYS[1], temp)\n" +
                        "end\n";
        jedis.eval(script, 1, "mylist", "10");
        assertThat(jedis.lrange("mylist", 0, -1)).containsExactly("1", "2", "3", "5", "8", "13", "21", "34", "55");
    }

    @Test
    void trailingComment(Jedis jedis) {
        assertThat(jedis.eval("return 'hello' --trailing comment", 0)).isEqualTo("hello");
    }

    @Test
    void manyArgumentsTest(Jedis jedis) {
        String script = "return redis.call('SADD', 'myset', 1, 2, 3, 4, 5, 6)";
        jedis.eval(script, 0);
        assertThat(jedis.scard("myset")).isEqualTo(6);
    }

    @Test
    void booleanTrueConversion(Jedis jedis) {
        String script = "return true";
        assertThat(jedis.eval(script, 0)).isEqualTo(1L);
    }

    @Test
    void booleanFalseConversion(Jedis jedis) {
        String script = "return false";
        assertThat(jedis.eval(script, 0)).isNull();
    }

    @Test
    void sha1hexImplementation(Jedis jedis) {
        String script = "return redis.sha1hex('Pizza & Mandolino')";
        assertThat(jedis.eval(script, 0)).isEqualTo("74822d82031af7493c20eefa13bd07ec4fada82f");
    }

    @Test
    void selectUsesSelectedDB(Jedis jedis) {
        jedis.select(5);
        jedis.set("foo", "DB5");
        jedis.select(6);
        jedis.set("foo", "DB6");
        jedis.select(5);
        assertThat(jedis.eval("return redis.call('get', 'foo')")).isEqualTo("DB5");
    }

    @Test
    void luaSelectDoesNotAffectSelectedDB(Jedis jedis) {
        jedis.select(5);
        jedis.set("foo", "DB5");
        jedis.select(6);
        jedis.set("foo", "DB6");
        assertThat(jedis.eval("redis.call('select', 5); return redis.call('get', 'foo')")).isEqualTo("DB5");
        assertThat(jedis.get("foo")).isEqualTo("DB6");
    }

    @Test
    public void luaReturnsNullFromEmptyMap(Jedis jedis) {
        String s = "return redis.call('hget', KEYS[1], ARGV[1])";
        Object res = jedis.eval(s, Collections.singletonList("foo"),
                Collections.singletonList("bar"));
        assertThat(res).isNull();
    }

    @Test
    public void luaReturnsNullFromNonExistentKey(Jedis jedis) {
        String s = "return redis.call('get', KEYS[1])";
        Object res = jedis.eval(s, Collections.singletonList("foo"),
                Collections.emptyList());
        assertThat(res).isNull();
    }

    @Test
    public void callReturnsFalseFromNonExistingKey(Jedis jedis) {
        Object result = jedis.eval(
                "local val = redis.call('get', KEYS[1]); return val ~= false; ",
                Collections.singletonList("an-example-key"),
                Collections.emptyList()
        );
        assertThat(result).isNull();
    }

    @Test
    public void callReturnsNonFalseForExistingKey(Jedis jedis) {
        jedis.set("an-example-key", "17");
        Object result = jedis.eval("local val = redis.call('get', KEYS[1]); return val ~= false; ",
                Collections.singletonList("an-example-key"),
                Collections.emptyList()
        );
        assertThat(result).isEqualTo(1L);
    }

    @Test
    public void evalUnpackTest(Jedis jedis) {
        jedis.eval("redis.call(\"SADD\", \"myset\", unpack({ \"the\", \"quick\", \"brown\", \"fox\" }))");
        assertThat(jedis.smembers("myset"))
                .containsExactly("the", "quick", "brown", "fox");
    }

    @Test
    @Skip(value = VALKEY,
            description = "FCALL inside EVAL returns a Valkey-branded error with a line number."
                    + " The expected reply includes the script SHA.")
    void fcallIsDisallowedWithinEval(Jedis jedis) {
        jedis.functionLoad(
                """
                        #!lua name=lib
                        redis.register_function('hi', function(KEYS, ARGV)
                          return 'hello'
                        end)
                        """
        );
        assertThatThrownBy(() -> jedis.eval("return redis.call('FCALL', 'hi', 0)"))
                .isInstanceOf(JedisDataException.class)
                .hasMessageMatching("ERR This (Redis )?command is not allowed from script script: 568d8a3146d3d5a681ae253943c39e85992988cd, on @user_script:1\\.");
    }

    @Test
    @Skip(value = VALKEY,
            description = "EVAL inside EVAL returns a Valkey-branded error with a line number."
                    + " The expected reply includes the script SHA.")
    void evalIsDisallowedWithinEval(Jedis jedis) {
        assertThatThrownBy(() -> jedis.eval("return redis.call('EVAL', 'return \\'hello\\'', 0)"))
                .isInstanceOf(JedisDataException.class)
                .hasMessageMatching("ERR This (Redis )?command is not allowed from script script: c08c71e86d62945318beb66b1d3a6fff237c2906, on @user_script:1\\.");
    }

    @Test
    @Skip(value = VALKEY,
            description = "FUNCTION inside EVAL returns a Valkey-branded error with a line number."
                    + " The expected reply includes the script SHA.")
    void functionIsDisallowedWithinEval(Jedis jedis) {
        assertThatThrownBy(() -> jedis.eval("return redis.call('FUNCTION', 'LIST')"))
                .isInstanceOf(JedisDataException.class)
                .hasMessageMatching("ERR This (Redis )?command is not allowed from script script: 716b79376633ef2b497d914a260f58c36a4b915e, on @user_script:1\\.");
    }
}

package com.github.fppt.jedismock.comparisontests.scripting;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import com.github.fppt.jedismock.comparisontests.Skip;
import com.github.fppt.jedismock.operations.scripting.Script;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import static com.github.fppt.jedismock.comparisontests.KeyValueStore.Implementation.VALKEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
class EvalShaTest {

    @Test
    public void evalShaWorksLowercase(Jedis jedis) {
        String script =
                "redis.call('SADD', 'foo', 'bar')\n" +
                        "return 'Hello, scripting! (lowercase SHA)'";
        Object evalResult = jedis.eval(script, 0);
        String sha = Script.getScriptSHA(script).toLowerCase();
        assertThat(jedis.scriptExists(sha)).isTrue();
        assertThat(jedis.evalsha(sha, 0)).isEqualTo(evalResult);
    }

    @Test
    public void evalShaWorksUppercase(Jedis jedis) {
        String script =
                "redis.call('SADD', 'foo', 'bar')\n" +
                        "return 'Hello, scripting! (uppercase SHA)'";
        Object evalResult = jedis.eval(script, 0);
        String sha = Script.getScriptSHA(script).toUpperCase();
        assertThat(jedis.scriptExists(sha)).isTrue();
        assertThat(jedis.evalsha(sha, 0)).isEqualTo(evalResult);
    }


    @Test
    public void evalShaWithScriptLoadingWorks(Jedis jedis) {
        String script = "return 'Hello, ' .. ARGV[1] .. '!'";
        String sha = jedis.scriptLoad(script);
        assertThat(jedis.evalsha(sha, 0, "world")).isEqualTo("Hello, world!");
    }

    @Test
    @Skip(value = VALKEY,
            description = "An unknown SHA returns 'NOSCRIPT No matching script.'."
                    + " The expected reply also says 'Please use EVAL.'.")
    public void evalShaNotFoundExceptionIsCorrect(Jedis jedis) {
        assertThatThrownBy(() -> jedis.evalsha("abc", 0))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("NOSCRIPT No matching script. Please use EVAL.");
    }
}

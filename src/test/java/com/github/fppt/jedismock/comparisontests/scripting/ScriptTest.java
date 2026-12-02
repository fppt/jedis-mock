package com.github.fppt.jedismock.comparisontests.scripting;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import static org.assertj.core.api.Assertions.assertThat;

@ComparisonTest(source = KeyValueStore.class)
class ScriptTest {

    @Test
    public void loadTest(Jedis jedis) {
        String sha = jedis.scriptLoad("return 'Hello'");
        assertThat(sha.toLowerCase()).isEqualTo(sha);
        assertThat(jedis.evalsha(sha)).isEqualTo("Hello");
        assertThat(jedis.scriptExists(sha)).isTrue();
    }

    @Test
    public void loadParametrizedTest(Jedis jedis) {
        String sha = jedis.scriptLoad("return ARGV[1]");
        String supposedReturn = "Hello, scripting!";
        Object response = jedis.evalsha(sha, 0, supposedReturn);
        assertThat(response).isInstanceOf(String.class).isEqualTo(supposedReturn);
        assertThat(jedis.scriptExists(sha)).isTrue();
    }

    @Test
    public void scriptFlushRemovesScripts(Jedis jedis) {
        String s1 = jedis.scriptLoad("return 1");
        String s2 = jedis.scriptLoad("return 2");
        assertThat(jedis.scriptExists(s1, s2)).containsExactly(true, true);
        jedis.scriptFlush();
        assertThat(jedis.scriptExists(s1, s2)).containsExactly(false, false);
    }
}

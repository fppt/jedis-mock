package com.github.fppt.jedismock.comparisontests.server;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code notify-keyspace-events} is not a verbatim string parameter: Redis
 * parses it into a set of event-class flags and {@code CONFIG GET} reports
 * the canonical form (the {@code A} alias collapses the classes it covers,
 * and the characters are emitted in a fixed order).
 */
@KeyValueStoresComparisonTest
public class NotifyKeyspaceEventsConfigTest {

    private static final String PARAM = "notify-keyspace-events";

    @ParameterizedTest
    @CsvSource({
        "KA, AK", "EA, AE", "KEA, AKE", "AKE, AKE", "A, A", "gKE, gKE",
        "$lshzxeKE, $lshzxeKE", "En, nE", "Kn, nK", "nKE, nKE", "mKE, KEm",
        "dKE, dKE", "Egx, gxE", "K, K", "'', ''"
    })
    public void flagsAreNormalizedOnRead(String input, String expected, Jedis jedis) {
        assertThat(jedis.configSet(PARAM, input)).isEqualTo("OK");
        assertThat(jedis.configGet(PARAM))
                .as("canonical form of '%s'", input)
                .containsEntry(PARAM, expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"Q", "Egq", "K E"})
    public void invalidEventClassCharacterIsRejected(String invalid, Jedis jedis) {
        jedis.configSet(PARAM, "gKE");
        assertThatThrownBy(() -> jedis.configSet(PARAM, invalid))
                .as("flags '%s'", invalid)
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR CONFIG SET failed (possibly related to argument '" + PARAM
                        + "') - Invalid event class character. Use 'Ag$lshzxeKEtmdn'.");
        //A rejected SET leaves the previous value in place
        assertThat(jedis.configGet(PARAM)).containsEntry(PARAM, "gKE");
        jedis.configSet(PARAM, "");
    }
}

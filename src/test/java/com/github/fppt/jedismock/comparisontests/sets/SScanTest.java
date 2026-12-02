package com.github.fppt.jedismock.comparisontests.sets;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static redis.clients.jedis.params.ScanParams.SCAN_POINTER_START;

@ComparisonTest(source = KeyValueStore.class)
public class SScanTest {
    private static final String key = "sscankey";

    @Test
    public void sscanReturnsAllValues(Jedis jedis) {
        String[] values = new String[20];
        for (int i = 0; i < 20; i++) {
            values[i] = (21 - i) + "_value_" + i;
        }
        jedis.sadd(key, values);

        ScanResult<String> result = jedis.sscan(key, SCAN_POINTER_START, new ScanParams().count(30));

        assertThat(result.getResult())
                .contains(values[1])
                .hasSize(20);
    }

    @Test
    public void sscanReturnsPartialSet(Jedis jedis) {
        final int elementsNumber = 1120;
        String[] values = new String[elementsNumber];
        for (int i = 0; i < elementsNumber; i++) {
            values[i] = (elementsNumber + 1 - i) + "_value_" + i;
        }
        jedis.sadd(key, values);

        ScanResult<String> result = jedis.sscan(key, ScanParams.SCAN_POINTER_START, new ScanParams().count(13));
        assertThat(result.getCursor()).isNotEqualTo(SCAN_POINTER_START);
    }

    @Test
    public void sscanReturnsMatchingSet(Jedis jedis) {
        String[] values = new String[9];
        for (int i = 0; i < 9; i++) {
            values[i] = (21 - i) + "_value_" + i;
        }
        jedis.sadd(key, values);

        ScanResult<String> result = jedis.sscan(key, SCAN_POINTER_START,
                new ScanParams().match("21_value_0"));

        assertThat(result.getCursor()).isEqualTo(SCAN_POINTER_START);
        assertThat(result.getResult()).containsExactly(values[0]);
    }

    @Test
    public void sscanIterates(Jedis jedis) {
        final int numOfElements = 1145;

        String[] values = new String[numOfElements];
        for (int i = 0; i < numOfElements; i++) {
            values[i] = (numOfElements - i) + "_value_" + i;
        }
        jedis.sadd(key, values);

        Set<String> results = new HashSet<>();
        String cursor = ScanParams.SCAN_POINTER_START;
        int count = 0;
        do {
            ScanResult<String> result = jedis.sscan(key, cursor);
            cursor = result.getCursor();
            results.addAll(result.getResult());
            count++;
        } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
        assertThat(results).containsExactlyInAnyOrder(values);
        assertThat(count).isGreaterThan(1);

    }
}

package com.github.fppt.jedismock.comparisontests.strings;

import com.github.fppt.jedismock.comparisontests.ComparisonBase;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.SetParams;

import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(ComparisonBase.class)
public class TestSet {

    private static final String INVALID_EXPIRE = "ERR invalid expire time in 'set' command";
    private static final String SET_KEY = "my_simple_key";
    private static final String SET_VALUE = "my_simple_value";
    private static final String SET_ANOTHER_VALUE = "another_value";

    // SET key value NX
    @TestTemplate
    public void testSetNX(Jedis jedis) {
        testSetNXWithParams(jedis, new SetParams().nx());
    }

    // SET key value XX
    @TestTemplate
    public void testSetXX(Jedis jedis) {
        testSetXXWithParams(jedis, new SetParams().xx());
    }

    @TestTemplate
    void testSetValueStartingWithJavaSerializationMagic(Jedis jedis) {
        byte[] key = "magic".getBytes();
        byte[] value = {(byte) 0xAC, (byte) 0xED, 0x00, 0x00};
        assertThat(jedis.set(key, value)).isEqualTo("OK");
        assertThat(jedis.get(key)).containsExactly(value);
    }

    @TestTemplate
    void testSetXXKey(Jedis jedis) {
        jedis.set("xx", "foo");
        assertThat(jedis.get("xx")).isEqualTo("foo");
    }

    // SET key value EX s
    @TestTemplate
    public void testSetEX(Jedis jedis) throws InterruptedException {
        testSetValueExpires(jedis, new SetParams().ex(1L));
    }

    // SET key value PX ms
    @TestTemplate
    public void testSetPX(Jedis jedis) throws InterruptedException {
        testSetValueExpires(jedis, new SetParams().px(1000L));
    }

    // SET key value EX s NX
    @TestTemplate
    public void testSetEXNXexpires(Jedis jedis) throws InterruptedException {
        testSetValueExpires(jedis, new SetParams().ex(1L).nx());
    }

    @TestTemplate
    public void testSetEXNXnotexists(Jedis jedis) {
        testSetNXWithParams(jedis, new SetParams().ex(1L).nx());
    }

    // SET key value PX ms NX
    @TestTemplate
    public void testSetPXNXexpires(Jedis jedis) throws InterruptedException {
        testSetValueExpires(jedis, new SetParams().px(1000L).nx());
    }

    @TestTemplate
    public void testSetPXNXnotexists(Jedis jedis) {
        testSetNXWithParams(jedis, new SetParams().px(1000L).nx());
    }

    // SET key value EX s XX
    @TestTemplate
    public void testSetEXXXexpires(Jedis jedis) throws InterruptedException {
        jedis.set(SET_KEY, SET_ANOTHER_VALUE);
        testSetValueExpires(jedis, new SetParams().ex(1L).xx());
    }

    @TestTemplate
    public void testSetEXXXnotexists(Jedis jedis) {
        testSetXXWithParams(jedis, new SetParams().ex(1L).xx());
    }

    // SET key value PX ms XX
    @TestTemplate
    public void testSetPXXXexpires(Jedis jedis) throws InterruptedException {
        jedis.set(SET_KEY, SET_ANOTHER_VALUE);
        testSetValueExpires(jedis, new SetParams().px(1000L).xx());
    }

    @TestTemplate
    public void testSetPXXXnotexists(Jedis jedis) {
        testSetXXWithParams(jedis, new SetParams().px(1000L).xx());
    }

    @TestTemplate
    public void testSetBadExpiration(Jedis jedis) {
        SoftAssertions softly = new SoftAssertions();
        LongStream.of(
                9223370399119966L,
                9223372036854776L,
                10000000000000000L,
                18446744073709561L,
                -9223372036854776L,
                -9999999999999999L,
                -100L,
                0L
        ).forEach(
                v -> softly.assertThatThrownBy(() ->
                                jedis.set("foo", "bar", SetParams.setParams().ex(v)))
                        .hasMessage("ERR invalid expire time in 'set' command")
        );
        softly.assertAll();
    }

    /**
     * EXAT and PXAT are already absolute, so — unlike EX and PX — the current
     * time is never added to them. They therefore accept deadlines that the
     * very same number overflows as a relative expiration.
     */
    @TestTemplate
    public void absoluteExpirationsAreNotOffsetByTheCurrentTime(Jedis jedis) {
        assertThat(jedis.set("exat", "v", SetParams.setParams().exAt(9223372036854775L)))
                .isEqualTo("OK");
        assertThat(jedis.ttl("exat")).isGreaterThan(0L);
        assertThat(jedis.set("pxat", "v", SetParams.setParams().pxAt(Long.MAX_VALUE)))
                .isEqualTo("OK");
        assertThat(jedis.pexpireTime("pxat")).isEqualTo(Long.MAX_VALUE);

        //The same magnitudes overflow once the current time is added to them
        assertThatThrownBy(() -> jedis.set("k", "v", SetParams.setParams().ex(9223372036854775L)))
                .hasMessage(INVALID_EXPIRE);
        assertThatThrownBy(() -> jedis.set("k", "v", SetParams.setParams().px(Long.MAX_VALUE)))
                .hasMessage(INVALID_EXPIRE);
    }

    @TestTemplate
    public void absoluteExpirationsStillRejectWhatRedisRejects(Jedis jedis) {
        SoftAssertions softly = new SoftAssertions();
        //Seconds are refused as soon as they overflow milliseconds
        softly.assertThatThrownBy(() -> jedis.set("k", "v", SetParams.setParams().exAt(9223372036854776L)))
                .hasMessage(INVALID_EXPIRE);
        softly.assertThatThrownBy(() -> jedis.set("k", "v", SetParams.setParams().exAt(Long.MAX_VALUE)))
                .hasMessage(INVALID_EXPIRE);
        //A non-positive deadline is out of range for the absolute options too
        for (long bad : new long[]{0L, -1L}) {
            softly.assertThatThrownBy(() -> jedis.set("k", "v", SetParams.setParams().exAt(bad)))
                    .hasMessage(INVALID_EXPIRE);
            softly.assertThatThrownBy(() -> jedis.set("k", "v", SetParams.setParams().pxAt(bad)))
                    .hasMessage(INVALID_EXPIRE);
        }
        softly.assertAll();
        assertThat(jedis.exists("k")).isFalse();
    }

    @TestTemplate
    public void keepTTL(Jedis jedis) {
        long exat = System.currentTimeMillis() / 1000 + 1050;
        jedis.set(SET_KEY, SET_VALUE);
        jedis.expireAt(SET_KEY, exat);
        jedis.set(SET_KEY, SET_ANOTHER_VALUE, SetParams.setParams().keepTtl());
        assertThat(jedis.expireTime(SET_KEY)).isEqualTo(exat);
    }

    @TestTemplate
    public void keepTTLNonExistent(Jedis jedis) {
        String NON_EXISTENT = "whatchamacallit";
        assertThat(jedis.exists(NON_EXISTENT)).isFalse();
        jedis.set(NON_EXISTENT, SET_VALUE, SetParams.setParams().keepTtl());
        assertThat(jedis.get(NON_EXISTENT)).isEqualTo(SET_VALUE);
    }

    /**
     * NX and XX ask only whether the key is there, never what it holds, so a
     * key of another type is ordinary input to them rather than a WRONGTYPE.
     */
    @TestTemplate
    public void nxAndXxLookAtPresenceNotType(Jedis jedis) {
        jedis.rpush("mylist", "a");
        //Present, so NX declines — and says so with a nil, not an error
        assertThat(jedis.set("mylist", "v", SetParams.setParams().nx())).isNull();
        assertThat(jedis.type("mylist")).isEqualTo("list");
        //Present, so XX writes, replacing the list with a string
        assertThat(jedis.set("mylist", "v2", SetParams.setParams().xx())).isEqualTo("OK");
        assertThat(jedis.type("mylist")).isEqualTo("string");
        assertThat(jedis.get("mylist")).isEqualTo("v2");
    }

    @TestTemplate
    public void xxReplacesAnyTypeAndStillSetsTheExpiration(Jedis jedis) {
        jedis.hset("myhash", "f", "v");
        assertThat(jedis.set("myhash", "v2", SetParams.setParams().xx().ex(100L))).isEqualTo("OK");
        assertThat(jedis.get("myhash")).isEqualTo("v2");
        assertThat(jedis.ttl("myhash")).isEqualTo(100L);
    }

    @TestTemplate
    public void plainSetReplacesAnyType(Jedis jedis) {
        jedis.sadd("myset", "a");
        assertThat(jedis.set("myset", "v")).isEqualTo("OK");
        assertThat(jedis.get("myset")).isEqualTo("v");
    }

    @TestTemplate
    public void nxOnAKeyWhoseExpirationHasPassedTreatsItAsAbsent(Jedis jedis) throws InterruptedException {
        jedis.set(SET_KEY, SET_ANOTHER_VALUE, SetParams.setParams().px(50L));
        Thread.sleep(150);
        assertThat(jedis.set(SET_KEY, SET_VALUE, SetParams.setParams().nx())).isEqualTo("OK");
        assertThat(jedis.get(SET_KEY)).isEqualTo(SET_VALUE);
    }

    @TestTemplate
    public void testSetNonUTF8binary(Jedis jedis) {
        byte[] msg = new byte[]{(byte) 0xbe};
        jedis.set("foo".getBytes(), msg);
        assertThat(jedis.get("foo".getBytes())).containsExactlyInAnyOrder(msg);
    }

    @TestTemplate
    public void testSetEmptyString(Jedis jedis) {
        jedis.set("foo", "");
        assertThat(jedis.get("foo")).isEqualTo("");
    }

    private void testSetValueExpires(Jedis jedis, SetParams setParams) throws InterruptedException {
        assertThat(jedis.set(SET_KEY, SET_VALUE, setParams)).isEqualTo("OK");
        assertThat(jedis.get(SET_KEY)).isEqualTo(SET_VALUE);
        Thread.sleep(1100);
        assertThat(jedis.get(SET_KEY)).isNull();
    }

    private void testSetNXWithParams(Jedis jedis, SetParams setParams) {
        assertThat(jedis.set(SET_KEY, SET_VALUE, setParams)).isEqualTo("OK");
        assertThat(jedis.get(SET_KEY)).isEqualTo(SET_VALUE);
        assertThat(jedis.set(SET_KEY, SET_ANOTHER_VALUE, setParams)).isNull();
        assertThat(jedis.get(SET_KEY)).isEqualTo(SET_VALUE);
        assertThat(jedis.del(SET_KEY)).isEqualTo(1);
    }

    private void testSetXXWithParams(Jedis jedis, SetParams setParams) {
        assertThat(jedis.set(SET_KEY, SET_VALUE, setParams)).isNull();
        assertThat(jedis.get(SET_KEY)).isNull();
        assertThat(jedis.set(SET_KEY, SET_ANOTHER_VALUE)).isEqualTo("OK");
        assertThat(jedis.set(SET_KEY, SET_VALUE, setParams)).isEqualTo("OK");
        assertThat(jedis.get(SET_KEY)).isEqualTo(SET_VALUE);
        assertThat(jedis.del(SET_KEY)).isEqualTo(1);
    }

    @TestTemplate
    void testSetExat(Jedis jedis) {
        long exat = System.currentTimeMillis() / 1000 + 1050;
        jedis.set(SET_KEY, SET_VALUE, SetParams.setParams().exAt(exat));
        assertThat(jedis.expireTime(SET_KEY)).isEqualTo(exat);
    }

    @TestTemplate
    void testSetPExat(Jedis jedis) {
        long pxat = System.currentTimeMillis() + 100500;
        jedis.set(SET_KEY, SET_VALUE, SetParams.setParams().pxAt(pxat));
        assertThat(jedis.pexpireTime(SET_KEY)).isEqualTo(pxat);
    }

}

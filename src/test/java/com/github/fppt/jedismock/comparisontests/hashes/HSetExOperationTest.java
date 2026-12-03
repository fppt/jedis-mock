package com.github.fppt.jedismock.comparisontests.hashes;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import com.github.fppt.jedismock.comparisontests.Skip;
import com.github.fppt.jedismock.comparisontests.notifications.NotificationCollector;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.atpfivt.elara.api.ComparisonArguments;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisDataException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import redis.clients.jedis.params.HSetExParams;

import static com.github.fppt.jedismock.comparisontests.KeyValueStore.Implementation.VALKEY;
import static com.github.fppt.jedismock.comparisontests.notifications.NotificationCollector.collectorFor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

import static org.assertj.core.api.InstanceOfAssertFactories.LONG;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static redis.clients.jedis.params.HSetExParams.hSetExParams;

@ComparisonTest(source = KeyValueStore.class)
public class HSetExOperationTest {

    private static final String WRONG_ARITY = "ERR wrong number of arguments for 'hsetex' command";
    private static final String HASH = "hash";
    private static final String FIELD_1 = "field1";
    private static final String VALUE_1 = "value1";
    private static final String FIELD_2 = "field2";
    private static final String VALUE_2 = "value2";
    private static final String FIELD_3 = "field3";
    private static final String VALUE_3 = "value3";
    private static final String FIELD_4 = "field4";
    private static final String VALUE_4 = "value4";

    @BeforeEach
    public void setUp(Jedis jedis) {
        jedis.flushAll();
    }

    @Test
    public void hSetExCanUnconditionallySetASingleFieldWithNoExpiry(Jedis jedis) {
        assertThat(jedis.hgetAll(HASH)).isEmpty();

        assertThat(jedis.hsetex(HASH, hSetExParams(), FIELD_1, VALUE_1)).isEqualTo(1);

        assertThat(jedis.hgetAll(HASH)).containsOnly(entry(FIELD_1, VALUE_1));
        assertThat(jedis.httl(HASH, FIELD_1)).containsExactly(-1L);
    }

    @Test
    public void hSetExCanUnconditionallySetMultipleFieldsWithNoExpiry(Jedis jedis) {
        assertThat(jedis.hgetAll(HASH)).isEmpty();

        assertThat(jedis.hsetex(HASH, hSetExParams(), Map.of(FIELD_1, VALUE_1, FIELD_2, VALUE_2))).isEqualTo(1);

        assertThat(jedis.hgetAll(HASH)).containsOnly(entry(FIELD_1, VALUE_1), entry(FIELD_2, VALUE_2));
        assertThat(jedis.httl(HASH, FIELD_1, FIELD_2)).containsOnly(-1L);
    }

    @ParameterizedTest
    @ComparisonArguments(1)
    @MethodSource("futureExpiryOptions")
    public void hSetExCanUnconditionallySetMultipleFieldsWithExpiry(Supplier<HSetExParams> expiry, Jedis jedis) {
        assertThat(jedis.hsetex(HASH, expiry.get(), Map.of(FIELD_1, VALUE_1, FIELD_2, VALUE_2))).isEqualTo(1);
        assertThat(jedis.hgetAll(HASH)).containsOnly(entry(FIELD_1, VALUE_1), entry(FIELD_2, VALUE_2));
        assertThat(jedis.httl(HASH, FIELD_1, FIELD_2)).allSatisfy(ttl -> assertThat(ttl).isBetween(90L, 101L));
    }

    static Stream<Named<Supplier<HSetExParams>>> futureExpiryOptions() {
        return Stream.of(
                named("EX 100", () -> hSetExParams().ex(100)),
                named("EXAT +100s", () -> hSetExParams().exAt(Instant.now().getEpochSecond() + 100)),
                named("PX 100000", () -> hSetExParams().px(100 * 1000)),
                named("PXAT +100s", () -> hSetExParams().pxAt(Instant.now().toEpochMilli() + 100 * 1000)));
    }

    @Test
    public void hSetExCanUnconditionallySetMultipleFieldsWithoutAlteringExistingTtls(Jedis jedis) {
        jedis.hset(HASH, Map.of(FIELD_1, VALUE_1, FIELD_2, VALUE_2, FIELD_3, VALUE_3));
        jedis.hexpire(HASH, 100, FIELD_1);
        jedis.hexpire(HASH, 200, FIELD_3);
        assertThat(jedis.httl(HASH, FIELD_1, FIELD_2, FIELD_3, FIELD_4)).satisfiesExactly(
                (ttl) -> assertThat(ttl).isBetween(90L, 101L),
                (ttl) -> assertThat(ttl).isEqualTo(-1),
                (ttl) -> assertThat(ttl).isBetween(190L, 201L),
                (ttl) -> assertThat(ttl).isEqualTo(-2)
        );

        assertThat(jedis.hsetex(HASH, hSetExParams().keepTtl(), Map.of(FIELD_1, VALUE_1, FIELD_2, VALUE_2, FIELD_4, VALUE_4))).isEqualTo(1);

        assertThat(jedis.hgetAll(HASH)).containsOnly(entry(FIELD_1, VALUE_1), entry(FIELD_2, VALUE_2), entry(FIELD_3, VALUE_3), entry(FIELD_4, VALUE_4));
        assertThat(jedis.httl(HASH, FIELD_1, FIELD_2, FIELD_3, FIELD_4)).satisfiesExactly(
                (ttl) -> assertThat(ttl).isBetween(80L, 101L),
                (ttl) -> assertThat(ttl).isEqualTo(-1),
                (ttl) -> assertThat(ttl).isBetween(180L, 201L),
                (ttl) -> assertThat(ttl).isEqualTo(-1)
        );
        assertThat(jedis.ttl(HASH)).isEqualTo(-1);
    }

    @Test
    public void hSetExErasesExistingTtlsByDefault(Jedis jedis) {
        jedis.hset(HASH, Map.of(FIELD_1, VALUE_1, FIELD_2, VALUE_2, FIELD_3, VALUE_3));
        jedis.hexpire(HASH, 100, FIELD_1);
        jedis.hexpire(HASH, 200, FIELD_3);
        assertThat(jedis.httl(HASH, FIELD_1, FIELD_2, FIELD_3, FIELD_4)).satisfiesExactly(
                (ttl) -> assertThat(ttl).isBetween(90L, 101L),
                (ttl) -> assertThat(ttl).isEqualTo(-1),
                (ttl) -> assertThat(ttl).isBetween(190L, 201L),
                (ttl) -> assertThat(ttl).isEqualTo(-2)
        );

        assertThat(jedis.hsetex(HASH, hSetExParams(), Map.of(FIELD_1, VALUE_1, FIELD_2, VALUE_2, FIELD_4, VALUE_4))).isEqualTo(1);

        assertThat(jedis.hgetAll(HASH)).containsOnly(entry(FIELD_1, VALUE_1), entry(FIELD_2, VALUE_2), entry(FIELD_3, VALUE_3), entry(FIELD_4, VALUE_4));
        assertThat(jedis.httl(HASH, FIELD_1, FIELD_2, FIELD_3, FIELD_4)).satisfiesExactly(
                (ttl) -> assertThat(ttl).isEqualTo(-1),
                (ttl) -> assertThat(ttl).isEqualTo(-1),
                (ttl) -> assertThat(ttl).isBetween(180L, 201L),
                (ttl) -> assertThat(ttl).isEqualTo(-1)
        );
    }

    @ParameterizedTest
    @ComparisonArguments(1)
    @MethodSource("elapsedExpiryOptions")
    public void hSetExDeletesFieldsWithZeroOrPastExpiry(Supplier<HSetExParams> expiry, Jedis jedis) {
        jedis.hset(HASH, FIELD_1, VALUE_1);
        assertThat(jedis.hexists(HASH, FIELD_1)).isTrue();

        assertThat(jedis.hsetex(HASH, expiry.get(), FIELD_1, VALUE_2)).isEqualTo(1);
        assertThat(jedis.hexists(HASH, FIELD_1)).isFalse();
    }

    static Stream<Named<Supplier<HSetExParams>>> elapsedExpiryOptions() {
        return Stream.of(
                named("EX 0", () -> hSetExParams().ex(0)),
                named("PX 0", () -> hSetExParams().px(0)),
                named("EXAT 0", () -> hSetExParams().exAt(0)),
                named("PXAT 0", () -> hSetExParams().pxAt(0)),
                named("EXAT now", () -> hSetExParams().exAt(Instant.now().getEpochSecond())),
                named("PXAT now", () -> hSetExParams().pxAt(Instant.now().toEpochMilli())));
    }

    @ParameterizedTest
    @ComparisonArguments(2)
    @MethodSource("fnxCases")
    public void hSetExCanSetFieldsOnlyIfNoneOfThemExist(Map<String, String> initialValues, boolean shouldUpdate, Jedis jedis) {
        assertConditionalUpdate(jedis, hSetExParams().fnx(), initialValues, shouldUpdate);
    }

    static Stream<Arguments> fnxCases() {
        return Stream.of(
                arguments(Map.of(), true),
                arguments(Map.of(FIELD_2, VALUE_2), true),
                arguments(Map.of(FIELD_2, VALUE_1), true),
                arguments(Map.of(FIELD_1, VALUE_1), false),
                arguments(Map.of(FIELD_1, VALUE_2), false),
                arguments(Map.of(FIELD_3, VALUE_2), false),
                arguments(Map.of(FIELD_1, VALUE_1, FIELD_3, VALUE_3), false),
                arguments(Map.of(FIELD_1, VALUE_1, FIELD_2, VALUE_2, FIELD_3, VALUE_3), false));
    }

    @ParameterizedTest
    @ComparisonArguments(2)
    @MethodSource("fxxCases")
    public void hSetExCanSetFieldsOnlyIfAllOfThemExist(Map<String, String> initialValues, boolean shouldUpdate, Jedis jedis) {
        assertConditionalUpdate(jedis, hSetExParams().fxx(), initialValues, shouldUpdate);
    }

    static Stream<Arguments> fxxCases() {
        return Stream.of(
                arguments(Map.of(), false),
                arguments(Map.of(FIELD_2, VALUE_2), false),
                arguments(Map.of(FIELD_2, VALUE_1), false),
                arguments(Map.of(FIELD_3, VALUE_3), false),
                arguments(Map.of(FIELD_1, VALUE_1, FIELD_3, VALUE_3), true),
                arguments(Map.of(FIELD_1, VALUE_2, FIELD_3, VALUE_2), true),
                arguments(Map.of(FIELD_1, VALUE_1, FIELD_2, VALUE_2, FIELD_3, VALUE_3), true));
    }

    private static void assertConditionalUpdate(Jedis jedis, HSetExParams params,
                                                Map<String, String> initialValues, boolean shouldUpdate) {
        if (!initialValues.isEmpty()) {
            jedis.hset(HASH, initialValues);
        }

        Map<String, String> newValues = Map.of(FIELD_1, VALUE_1, FIELD_3, VALUE_3);
        assertThat(jedis.hsetex(HASH, params, newValues)).isEqualTo(shouldUpdate ? 1 : 0);

        Map<String, String> expectedValues = new HashMap<>(initialValues);
        if (shouldUpdate) {
            expectedValues.putAll(newValues);
        }
        assertThat(jedis.hgetAll(HASH)).containsExactlyInAnyOrderEntriesOf(expectedValues);
    }

    @ParameterizedTest
    @ComparisonArguments(1)
    @MethodSource("optionsWithoutFields")
    @Skip(value = VALKEY,
            description = "FNX and EX with an empty field set return a numfields validation error."
                    + " The expected reply reports a wrong number of HSETEX arguments.")
    public void hSetExWithNoFields(HSetExParams params, Jedis jedis) {
        assertThat(jedis.hgetAll(HASH)).isEmpty();
        assertThatThrownBy(() -> jedis.hsetex(HASH, params, Map.of()))
                .isInstanceOf(JedisDataException.class)
                .hasMessage(WRONG_ARITY);
        assertThat(jedis.hgetAll(HASH)).isEmpty();
    }

    static Stream<Named<HSetExParams>> optionsWithoutFields() {
        return Stream.of(
                named("no options", hSetExParams()),
                named("FNX EX 1", hSetExParams().fnx().ex(1)));
    }

    @ParameterizedTest
    @ComparisonArguments(1)
    @MethodSource("argumentsWithMissingValues")
    @Skip(value = VALKEY,
            description = "HSETEX with FNX and a missing field value returns a field-count error."
                    + " The expected reply reports a wrong number of HSETEX arguments.")
    public void hSetExWithMissingValue(List<String> args, Jedis jedis) {
        assertThat(jedis.hgetAll(HASH)).isEmpty();
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.HSETEX, args.toArray(String[]::new)))
                .isInstanceOf(JedisDataException.class)
                .hasMessage(WRONG_ARITY);
        assertThat(jedis.hgetAll(HASH)).isEmpty();
    }

    static Stream<List<String>> argumentsWithMissingValues() {
        return Stream.of(
                List.of(HASH, "FIELDS", "1", FIELD_1),
                List.of(HASH, "FNX", "FIELDS", "1", FIELD_1),
                List.of(HASH, "FIELDS", "2", FIELD_1, VALUE_1, FIELD_2));
    }

    @Test
    public void hSetExIgnoresFieldsArgCasing(Jedis jedis) {
        assertThat(jedis.hgetAll(HASH)).isEmpty();

        assertThat(jedis.sendCommand(Protocol.Command.HSETEX, HASH, "FiElDs", "2", FIELD_1, VALUE_1, FIELD_2, VALUE_2))
                .asInstanceOf(LONG)
                .isEqualTo(1);

        assertThat(jedis.hgetAll(HASH)).containsOnly(entry(FIELD_1, VALUE_1), entry(FIELD_2, VALUE_2));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @ComparisonArguments(2)
    @MethodSource("invalidFieldsArguments")
    @Skip(value = VALKEY,
            description = "A repeated FIELDS clause produces a field-count error."
                    + " The expected reply reports a wrong number of HSETEX arguments.")
    public void hSetExReturnsErrorWhenFieldsArgIsIncorrect(List<String> args, String expected, Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.HSETEX, args.toArray(String[]::new)))
                .isInstanceOf(JedisDataException.class)
                .hasMessage(expected);
        assertThat(jedis.hgetAll(HASH)).isEmpty();
    }

    static Stream<Arguments> invalidFieldsArguments() {
        String unknownArgument = "ERR unknown argument: NOTFIELDS";
        return Stream.of(
                arguments(List.of(HASH), WRONG_ARITY),
                arguments(List.of(HASH, "FIELDS", "1", FIELD_1, VALUE_1, "FIELDS", "1", FIELD_2, VALUE_2), WRONG_ARITY),
                arguments(List.of(HASH, "NOTFIELDS", "2", FIELD_1, VALUE_1, FIELD_2, VALUE_2), unknownArgument),
                arguments(List.of(HASH, "FNX", "NOTFIELDS", "2", FIELD_1, VALUE_1, FIELD_2, VALUE_2), unknownArgument),
                arguments(List.of(HASH, "EX", "1", "NOTFIELDS", "2", FIELD_1, VALUE_1, FIELD_2, VALUE_2), unknownArgument),
                arguments(List.of(HASH, "FNX", "EX", "1", "NOTFIELDS", "2", FIELD_1, VALUE_1, FIELD_2, VALUE_2),
                        unknownArgument));
    }

    @ParameterizedTest(name = "[{index}] {0}")
    @ComparisonArguments(2)
    @MethodSource("invalidFieldCountArguments")
    @Skip(value = VALKEY,
            description = "Missing or mismatched HSETEX field counts return a numfields validation error."
                    + " The expected reply reports the wrong command arity.")
    public void hSetExReturnsErrorWhenNumFieldsIsIncorrect(List<String> args, String expected, Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.HSETEX, args.toArray(String[]::new)))
                .isInstanceOf(JedisDataException.class)
                .hasMessage(expected);
        assertThat(jedis.hgetAll(HASH)).isEmpty();
    }

    static Stream<Arguments> invalidFieldCountArguments() {
        String invalidCount = "ERR invalid number of fields";
        return Stream.of(
                arguments(List.of(HASH), WRONG_ARITY),
                arguments(List.of(HASH, "FIELDS"), WRONG_ARITY),
                arguments(List.of(HASH, "FNX", "FIELDS"), WRONG_ARITY),
                arguments(List.of(HASH, "EX", "1", "FIELDS"), WRONG_ARITY),
                arguments(List.of(HASH, "FNX", "EX", "1", "FIELDS"), WRONG_ARITY),
                arguments(List.of(HASH, "FNX", "EX", "1", "FIELDS", "0", FIELD_1), WRONG_ARITY),
                arguments(List.of(HASH, "FIELDS", "1", FIELD_1, VALUE_1, FIELD_3, VALUE_3), WRONG_ARITY),
                arguments(List.of(HASH, "FIELDS", "3", FIELD_1, VALUE_1, FIELD_3, VALUE_3), WRONG_ARITY),
                arguments(List.of(HASH, "FIELDS", "not a number", FIELD_1, VALUE_1, FIELD_3, VALUE_3), invalidCount),
                arguments(List.of(HASH, "FIELDS", "-1", FIELD_1, VALUE_1, FIELD_3, VALUE_3), invalidCount),
                arguments(List.of(HASH, "FIELDS", "0", FIELD_1, VALUE_1), invalidCount),
                arguments(List.of(HASH, "FIELDS", "0", FIELD_1, VALUE_1, FIELD_3), invalidCount),
                arguments(List.of(HASH, "FIELDS", "0", FIELD_1, VALUE_1, FIELD_3, VALUE_3), invalidCount));
    }

    @ParameterizedTest(name = "[{index}] {0} {1}")
    @ComparisonArguments(3)
    @MethodSource("invalidExpiryArguments")
    @Skip(value = VALKEY,
            description = "HSETEX with a negative TTL returns a command-specific invalid expire time error."
                    + " The expected reply specifies that the TTL must be >= 0.")
    public void hSetExReturnsErrorWhenExpirationTimeArgumentIsIncorrect(String option, String value, String expected, Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(
                Protocol.Command.HSETEX, HASH, option, value, "FIELDS", "1", FIELD_1, VALUE_1))
                .isInstanceOf(JedisDataException.class)
                .hasMessage(expected);
        assertThat(jedis.hgetAll(HASH)).isEmpty();
    }

    static Stream<Arguments> invalidExpiryArguments() {
        String invalidInteger = "ERR value is not an integer or out of range";
        return Stream.concat(
                Stream.of("EX", "PX", "EXAT", "PXAT").flatMap(option -> Stream.of(
                        arguments(option, "not a number", invalidInteger),
                        arguments(option, "1.2", invalidInteger),
                        arguments(option, "9223372036854775808", invalidInteger),
                        arguments(option, "-1", "ERR invalid expire time, must be >= 0"))),
                Stream.of("EX", "PX", "EXAT").map(option ->
                        arguments(option, Long.toString(Long.MAX_VALUE), "ERR invalid expire time in 'hsetex' command")));
    }

    @ParameterizedTest
    @ComparisonArguments(1)
    @MethodSource("preFieldsOptionOrders")
    public void hSetExAcceptsPreFieldsOptionsInAnyOrder(List<String> args, Jedis jedis) {
        jedis.sendCommand(Protocol.Command.HSETEX, args.toArray(String[]::new));
        assertThat(jedis.hgetAll(HASH)).containsOnly(entry(FIELD_1, VALUE_1));
    }

    static Stream<List<String>> preFieldsOptionOrders() {
        return Stream.of(
                List.of(HASH, "EX", "1", "FNX", "FIELDS", "1", FIELD_1, VALUE_1),
                List.of(HASH, "FNX", "EX", "1", "FIELDS", "1", FIELD_1, VALUE_1));
    }

    @Test
    @Skip(value = VALKEY,
            description = "HSETEX with both FNX and FXX returns ERR syntax error."
                    + " The expected reply explicitly reports the conflict between FNX and FXX.")
    public void hSetExRejectsConflictingFnxAndFxx(Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.HSETEX, HASH, "FXX", "FNX", "FIELDS", "1", FIELD_1, VALUE_1))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR Only one of FXX or FNX arguments can be specified");

        assertThat(jedis.hgetAll(HASH)).isEmpty();
    }

    @ParameterizedTest
    @ComparisonArguments(2)
    @MethodSource("conflictingExpiryOptions")
    @Skip(value = VALKEY,
            description = "HSETEX accepts repeated copies of one expiration option and applies the last TTL."
                    + " The test expects the repeated option to be rejected.")
    public void hSetExRejectsConflictingExpiryOptions(List<String> first, List<String> second, Jedis jedis) {
        List<String> args = new ArrayList<>();
        args.add(HASH);
        args.addAll(first);
        args.addAll(second);
        args.addAll(List.of("FIELDS", "1", FIELD_1, VALUE_1));
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.HSETEX, args.toArray(String[]::new)))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified");
        assertThat(jedis.hgetAll(HASH)).isEmpty();
    }

    static Stream<Arguments> conflictingExpiryOptions() {
        List<List<String>> options = List.of(
                List.of("EX", "100"),
                List.of("PX", "100"),
                List.of("EXAT", "100"),
                List.of("PXAT", "100"),
                List.of("KEEPTTL"));
        return options.stream().flatMap(first -> options.stream().map(second -> arguments(first, second)));
    }

    @ParameterizedTest
    @ComparisonArguments(2)
    @CsvSource({"EX, 0", "PX, 0", "EXAT, 100", "PXAT, 100"})
    public void handlesSettingFieldOnLazilyExpiredFieldAndHash(String option, String value, Jedis jedis) {
        jedis.hsetex(HASH, hSetExParams().exAt(100), FIELD_1, VALUE_1);
        jedis.sendCommand(Protocol.Command.HSETEX, HASH, option, value, "FIELDS", "1", FIELD_1, VALUE_1);
        assertThat(jedis.hgetAll(HASH)).isEmpty();
    }

    @Test
    public void hSetExPublishesKeyspaceNotifications(Jedis jedis, HostAndPort hostAndPort) throws Exception {
        jedis.hset(HASH, FIELD_2, VALUE_2);
        jedis.hexpire(HASH, 100, FIELD_2);

        try (NotificationCollector events = collectorFor(jedis, hostAndPort, "KEgh")) {
            assertThat(jedis.hsetex(HASH, hSetExParams(), FIELD_1, VALUE_1)).isEqualTo(1);
            assertThat(events.next(2)).containsExactly(
                    "__keyspace@0__:" + HASH + " -> hset",
                    "__keyevent@0__:hset -> " + HASH);

            // Putting the same value into the same field still triggers a notification.
            assertThat(jedis.hsetex(HASH, hSetExParams(), FIELD_1, VALUE_1)).isEqualTo(1);
            assertThat(events.next(2)).containsExactly(
                    "__keyspace@0__:" + HASH + " -> hset",
                    "__keyevent@0__:hset -> " + HASH);

            assertThat(jedis.hsetex(HASH, hSetExParams().fnx(), FIELD_1, VALUE_1)).isEqualTo(0);
            assertThat(jedis.hsetex(HASH, hSetExParams(), FIELD_3, VALUE_3)).isEqualTo(1);
            assertThat(events.next(2)).containsExactly(
                    "__keyspace@0__:" + HASH + " -> hset",
                    "__keyevent@0__:hset -> " + HASH);

            assertThat(jedis.httl(HASH, FIELD_2)).singleElement().asInstanceOf(LONG).isGreaterThan(0);
            assertThat(jedis.hsetex(HASH, hSetExParams(), FIELD_2, VALUE_2)).isEqualTo(1);
            // hpersist is not generated, even though the field's TTL was removed.
            assertThat(events.next(2)).containsExactly(
                    "__keyspace@0__:" + HASH + " -> hset",
                    "__keyevent@0__:hset -> " + HASH);
            assertThat(jedis.httl(HASH, FIELD_2)).singleElement().asInstanceOf(LONG).isEqualTo(-1);

            assertThat(jedis.hsetex(HASH, hSetExParams(), Map.of(FIELD_1, VALUE_1, FIELD_4, VALUE_4))).isEqualTo(1);
            assertThat(events.next(2)).containsExactly(
                    "__keyspace@0__:" + HASH + " -> hset",
                    "__keyevent@0__:hset -> " + HASH);

            events.assertNoFurtherNotifications();
        }
    }
}

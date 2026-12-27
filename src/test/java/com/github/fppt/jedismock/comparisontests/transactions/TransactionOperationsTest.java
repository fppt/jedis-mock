package com.github.fppt.jedismock.comparisontests.transactions;

import com.github.fppt.jedismock.comparisontests.KeyValueStoresComparisonTest;
import com.github.fppt.jedismock.comparisontests.Skip;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import redis.clients.jedis.CommandArguments;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.Transaction;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.util.SafeEncoder;

import java.util.ArrayList;
import java.util.List;

import static com.github.fppt.jedismock.comparisontests.KeyValueStore.Implementation.VALKEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

@KeyValueStoresComparisonTest
public class TransactionOperationsTest {

    @Test
    public void whenTransactionWithMultiplePushesIsExecuted_EnsureResultsAreSaved(Jedis jedis) {
        String key = "my-list";
        assertThat(jedis.llen(key)).isEqualTo(0);

        Transaction transaction = jedis.multi();
        transaction.lpush(key, "1");
        transaction.lpush(key, "2");
        transaction.lpush(key, "3");
        transaction.exec();

        assertThat(jedis.llen(key)).isEqualTo(3);
    }

    @Test
    public void queuedOperationShouldReplyQueued(Jedis jedis) {
        assertThat((byte[]) jedis.sendCommand(Protocol.Command.MULTI)).asString().isEqualTo("OK");
        assertThat((byte[]) jedis.sendCommand(Protocol.Command.SET, "a".getBytes(), "b".getBytes()))
                .asString().isEqualTo("QUEUED");
        assertThat((byte[]) jedis.sendCommand(Protocol.Command.DISCARD)).asString().isEqualTo("OK");
    }

    @Test
    @Skip(value = VALKEY,
            description = "Nested MULTI returns a generic transaction error and makes EXEC abort."
                    + " The test expects the specific Redis nesting error and successful EXEC.")
    public void multiIsNotAllowedInMulti(Jedis jedis) {
        jedis.sendCommand(Protocol.Command.MULTI);
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.MULTI)).isInstanceOf(
                JedisDataException.class
        ).hasMessage("ERR MULTI calls can not be nested");
        jedis.sendCommand(Protocol.Command.EXEC);
    }

    @Test
    @Skip(value = VALKEY,
            description = "WATCH inside MULTI returns a generic transaction error and makes EXEC abort."
                    + " The test expects the specific Redis WATCH error and successful EXEC.")
    public void watchIsNotAllowedInMulti(Jedis jedis) {
        jedis.sendCommand(Protocol.Command.MULTI);
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.WATCH, "foo")).isInstanceOf(
                JedisDataException.class
        ).hasMessage("ERR WATCH inside MULTI is not allowed");
        jedis.sendCommand(Protocol.Command.EXEC);
    }

    @Test
    public void flushAllIsTransactional(Jedis jedis) {
        jedis.sendCommand(Protocol.Command.MULTI);
        assertThat((byte[]) jedis.sendCommand(Protocol.Command.FLUSHALL))
                .asString().isEqualTo("QUEUED");
        assertThat((ArrayList<?>) jedis.sendCommand(Protocol.Command.EXEC)).hasSize(1);
    }

    @Test
    public void execWithoutMulti(Jedis jedis) {
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.EXEC)).isInstanceOf(
                JedisDataException.class
        ).hasMessage("ERR EXEC without MULTI");
    }

    @Test
    public void discardTransactionOnError(Jedis jedis) {
        jedis.sendCommand(Protocol.Command.MULTI);
        jedis.sendCommand(Protocol.Command.SET, "foo", "bar");
        assertThatThrownBy(() -> jedis.sendCommand(() -> SafeEncoder.encode("no-such-command")))
                .isInstanceOf(JedisDataException.class);
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.EXEC)).isInstanceOf(
                JedisDataException.class
        ).hasMessage("EXECABORT Transaction discarded because of previous errors.");
        //Here we verify that error state was reset as well as transaction buffer
        jedis.sendCommand(Protocol.Command.MULTI);
        assertThat((ArrayList<?>) jedis.sendCommand(Protocol.Command.EXEC)).hasSize(0);
    }

    @Test
    public void commandFailingAtRunTimeDoesNotAbortTransaction(Jedis jedis) {
        jedis.set("str", "abc");
        Transaction transaction = jedis.multi();
        transaction.incr("str");
        transaction.lpush("str", "x");
        transaction.set("foo", "bar");
        List<Object> results = transaction.exec();
        assertThat(results).hasSize(3);
        assertThat(results.get(0)).isInstanceOfSatisfying(JedisDataException.class,
                e -> assertThat(e).hasMessage("ERR value is not an integer or out of range"));
        assertThat(results.get(1)).isInstanceOfSatisfying(JedisDataException.class,
                e -> assertThat(e).hasMessage("WRONGTYPE Operation against a key holding the wrong kind of value"));
        assertThat(results.get(2)).isEqualTo("OK");
        assertThat(jedis.get("foo")).isEqualTo("bar");
        //The failed commands are not left queued for the next transaction
        transaction = jedis.multi();
        transaction.set("foo", "baz");
        assertThat(transaction.exec()).containsExactly("OK");
    }

    @Test
    public void whenDiscardIsExecuted_EnsureResultsAreDiscarded(Jedis jedis) {
        String key = "my-list";
        assertThat(jedis.llen(key)).isEqualTo(0L);

        Transaction transaction = jedis.multi();
        transaction.lpush(key, "1");
        transaction.lpush(key, "2");
        transaction.discard();
        jedis.lpush(key, "3");

        assertThat(jedis.llen(key)).isEqualTo(1);
    }

    @Test
    public void whenUsingTransactionAndTryingToAccessJedis_Throw(Jedis jedis) {
        //Do Something random with Jedis
        assertThat(jedis.get("oobity-oobity-boo")).isNull();

        //Start transaction
        jedis.multi();
        assertThatThrownBy(() -> jedis.get("oobity-oobity-boo"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Cannot use Jedis when in Multi. Please use Transaction or reset jedis state.");
    }

    @ParameterizedTest
    @MethodSource("invalidTransactionArguments")
    public void commandWithInvalidArgArityIsRejected(Protocol.Command command, List<String> args, Jedis jedis) {
        try (Transaction transaction = jedis.multi()) {
            transaction.sendCommand(new CommandArguments(command).addObjects(args.toArray()));
            String arityError = "ERR wrong number of arguments for '%s' command".formatted(command.name().toLowerCase());
            assertThatThrownBy(transaction::exec)
                    .isInstanceOf(JedisDataException.class)
                    .hasMessage("EXECABORT Transaction discarded because of previous errors.")
                    .hasSuppressedException(new JedisDataException(arityError));
        }
    }

    static Stream<Arguments> invalidTransactionArguments() {
        return Stream.of(
                arguments(Protocol.Command.GET, List.of()),
                arguments(Protocol.Command.GET, List.of("foo", "bar")),
                arguments(Protocol.Command.SET, List.of()),
                arguments(Protocol.Command.SET, List.of("foo")),
                arguments(Protocol.Command.HSETEX, List.of("hash key")));
    }

    @Test
    public void multiWithWrongArityInsideTransactionDirtiesIt(Jedis jedis) {
        jedis.sendCommand(Protocol.Command.MULTI);
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.MULTI, "extra"))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR wrong number of arguments for 'multi' command");
        assertThat((byte[]) jedis.sendCommand(Protocol.Command.SET, "foo", "bar")).asString().isEqualTo("QUEUED");
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.EXEC))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("EXECABORT Transaction discarded because of previous errors.");
        assertThat(jedis.get("foo")).isNull();
    }

    @Test
    public void execWithWrongArityDiscardsTransactionNamingTheCause(Jedis jedis) {
        jedis.sendCommand(Protocol.Command.MULTI);
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.EXEC, "extra"))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("EXECABORT Transaction discarded because of: "
                        + "wrong number of arguments for 'exec' command");
        //The transaction is gone: the next command runs immediately.
        assertThat((byte[]) jedis.sendCommand(Protocol.Command.SET, "foo", "bar")).asString().isEqualTo("OK");
        assertThatThrownBy(() -> jedis.sendCommand(Protocol.Command.EXEC))
                .isInstanceOf(JedisDataException.class)
                .hasMessage("ERR EXEC without MULTI");
    }
}

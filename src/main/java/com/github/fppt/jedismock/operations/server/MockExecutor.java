package com.github.fppt.jedismock.operations.server;

import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.exception.ArgumentException;
import com.github.fppt.jedismock.exception.WrongValueTypeException;
import com.github.fppt.jedismock.operations.CommandDescriptor;
import com.github.fppt.jedismock.operations.CommandFactory;
import com.github.fppt.jedismock.operations.functions.LibraryInfo;
import com.github.fppt.jedismock.server.Response;
import com.github.fppt.jedismock.storage.OperationExecutorState;
import com.github.fppt.jedismock.storage.RedisBase;
import com.github.fppt.jedismock.storage.ScriptingManager;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.github.fppt.jedismock.server.Response.array;
import static com.github.fppt.jedismock.server.Response.bulkString;
import static com.github.fppt.jedismock.server.Response.integer;

public class MockExecutor {

    /**
     * The replies real Redis gives to a command issued while a script/function is timing
     * out. Kept verbatim so harmonized tests (and clients matching on it) behave
     * identically to a real server. Shared with {@link Shutdown}.
     */
    static final String BUSY_SCRIPT_MESSAGE =
            "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.";
    static final String BUSY_FUNCTION_MESSAGE =
            "BUSY Redis is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE.";

    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(MockExecutor.class);

    /**
     * Poll interval while waiting out a script that has not yet exceeded
     * lua-time-limit. Small enough that a fast script adds negligible latency,
     * large enough to avoid busy-spinning.
     */
    private static final long BUSY_POLL_MILLIS = 5L;

    private static final String UNKILLABLE_MESSAGE =
            "UNKILLABLE Sorry the script already executed write commands against the dataset. "
                    + "You can either wait the script termination or kill the server in a hard way "
                    + "using the SHUTDOWN NOSAVE command.";

    /**
     * Proceed with execution, mocking the Redis behaviour.
     * @param state Executor state, holding the shared database and connection-specific state.
     * @param name Command name.
     * @param commandParams Command parameters.
     */
    public static Slice proceed(OperationExecutorState state, String name, List<Slice> commandParams) {

        //A command of a client that has gone away is dropped, like one left unread
        //in a disconnected client's query buffer in real Redis. Checked here for
        //the commands served without the data lock (KILL, SHUTDOWN, ...), and
        //again under the lock below for the rest: a stale KILL or SHUTDOWN of a
        //client closed by a server stop must not act on a restarted server.
        if (state.owner().isClosed()) {
            return Response.SKIP;
        }

        //FUNCTION/SCRIPT KILL must take effect while a runaway script still holds the
        //global data lock, so it is handled here, before acquiring that lock.
        //Otherwise it would block behind the very script it is meant to abort.
        if (("function".equals(name) || "script".equals(name)) && !commandParams.isEmpty()
                && "kill".equalsIgnoreCase(commandParams.get(0).toString())) {
            ScriptingManager scripting = state.scriptingManager();
            ScriptingManager.ScriptType expectedScriptType =
                    "function".equals(name) ? ScriptingManager.ScriptType.FUNCTION : ScriptingManager.ScriptType.SCRIPT;
            switch (scripting.requestKill(expectedScriptType)) {
                case NOT_BUSY:
                    return Response.error("NOTBUSY No scripts in execution right now.");
                case UNKILLABLE:
                    //A script that already wrote to the dataset cannot be killed,
                    //so the server stays BUSY until it ends. Like Redis, this is
                    //decided before the script-vs-function mismatch: both KILL
                    //variants get UNKILLABLE.
                    return Response.error(UNKILLABLE_MESSAGE);
                case KILLED:
                    //Reply OK only once the script has actually aborted, so a command
                    //issued right after SCRIPT KILL no longer sees the script as busy.
                    scripting.awaitStopped();
                    return Response.OK;
                case WRONG_TYPE:
                default:
                    //SCRIPT KILL cannot kill a running FUNCTION and vice versa:
                    //fall through to the BUSY gate below, which names the right command.
                    break;
            }
        }

        //FUNCTION STATS is a read-only command that provides information on the
        //currently running function. It is handled here, without acquiring the
        //global data lock; otherwise it would block behind the very script it is
        //meant to return information about.
        if ("function".equals(name) && !commandParams.isEmpty()
                && "stats".equalsIgnoreCase(commandParams.get(0).toString())) {
            return functionStats(state.base(), state.scriptingManager());
        }

        //MULTI is allow-busy in real Redis and only flips this connection's
        //transaction flag (no shared data), so service it without the data lock.
        //Otherwise, while a script is busy, opening a transaction would either be
        //rejected with BUSY or block behind the running script — and then a data
        //command queued in that transaction could never get the BUSY error that
        //must dirty it (so EXEC would not abort, as real Redis requires).
        if ("multi".equals(name)) {
            CommandDescriptor multi = CommandFactory.lookup(name);
            try {
                multi.validateArity(commandParams.size());
            } catch (IllegalArgumentException e) {
                //A malformed MULTI inside an open transaction is a rejected
                //command like any other: it dirties the transaction.
                state.errorTransaction();
                return Response.error(e.getMessage());
            }
            return multi.instantiate(state, commandParams).execute();
        }

        //SHUTDOWN is the other command that must be served while a runaway script
        //holds the data lock (SHUTDOWN NOSAVE is the documented way out of an
        //unkillable script), so it is dispatched lock-free as well. Like Redis,
        //it is rejected at dispatch inside MULTI (dirtying the transaction).
        if ("shutdown".equals(name)) {
            if (state.isTransactionModeOn()) {
                state.errorTransaction();
                return Response.error("ERR Command not allowed inside a transaction");
            }
            return CommandFactory.lookup(name).instantiate(state, commandParams).execute();
        }

        //BUSY gate. While another connection runs a Lua script we must not block
        //on the data lock (we could never wake to reply); instead we check the
        //script's liveness *before* contending for the lock. A script that has
        //exceeded lua-time-limit makes us reply -BUSY; a younger one makes us
        //wait (polling, since a fast script finishes and we should then proceed).
        //Done on the script thread itself this would deadlock, but a script's own
        //redis.call goes through LuaRedisCallback, not here, so that can't happen.
        //
        //Note: this check is NOT atomic with acquiring the lock below. In a
        //microsecond-wide window a *different* connection's script could start
        //right after we observe "idle" here, so we would then block on the
        //monitor instead of replying BUSY. Closing that race would mean replacing
        //the intrinsic monitor with a ReentrantLock + Conditions (and migrating
        //the blocking-op wait/notify too); deemed not worth it for a mock.
        Slice busy = awaitScriptOrBusy(state, name);
        if (busy != null) {
            return busy;
        }

        synchronized (state.lock()) {
            //A command whose client went away while it waited for the lock is
            //dropped, like one left unread in a disconnected client's query
            //buffer in real Redis. This is also what lets a stopping server
            //drain the lock: a queued EVAL of a closed client must not start.
            if (state.owner().isClosed()) {
                return Response.SKIP;
            }
            try {
                CommandDescriptor command = CommandFactory.lookup(name);
                if (command == null) {
                    state.errorTransaction();
                    return Response.error(String.format("Unsupported operation: %s", name));
                }
                //Like Redis, a bad argument count is rejected before the operation
                //is even built, let alone run or queued (which then dirties the MULTI).
                try {
                    command.validateArity(commandParams.size());
                } catch (IllegalArgumentException e) {
                    if ("exec".equals(name) && state.isTransactionModeOn()) {
                        return abortExec(state, withoutErrPrefix(e.getMessage()));
                    }
                    throw e;
                }
                if (!command.transactional()) {
                    //Affects the server or client state, outside the context of a transaction.
                    return command.instantiate(state, commandParams).execute();
                }
                if (state.isTransactionModeOn()) {
                    state.tx().add(command.instantiate(state, commandParams));
                    return Response.clientResponse(name, Response.QUEUED);
                }
                return Response.clientResponse(name, command.instantiate(state, commandParams).execute());
            } catch (RuntimeException e) {
                state.errorTransaction();
                return errorReply(e);
            }
        }
    }

    /**
     * The error reply for a command that threw instead of returning one.
     * Shared by plain dispatch and by EXEC running a queued command, so both
     * report a failing command in the same way.
     * @param e the exception thrown while dispatching or executing the command.
     */
    public static Slice errorReply(RuntimeException e) {
        boolean expectedGuard = e instanceof ArgumentException
                || e instanceof IllegalArgumentException
                || e instanceof WrongValueTypeException;
        if (!expectedGuard) {
            LOG.error("Malformed request", e);
        }
        return Response.error(e.getMessage());
    }

    /**
     * If another connection is running a Lua script, wait for it: return a
     * {@code -BUSY} reply once it has exceeded {@code lua-time-limit}, or
     * {@code null} once it finishes (so the caller may proceed to the lock).
     * Polls rather than blocking on the data lock, because a thread blocked on
     * the monitor could never wake up to reply BUSY.
     *
     * @return the BUSY reply Slice, or {@code null} to proceed normally.
     */
    static Slice awaitScriptOrBusy(OperationExecutorState state, String name) {
        ScriptingManager scripting = state.scriptingManager();
        while (scripting.isRunning()) {
            if (scripting.isBusy()) {
                String busyMessage;
                switch (scripting.getRunningScriptType()) {
                    case SCRIPT:
                        busyMessage = BUSY_SCRIPT_MESSAGE;
                        break;
                    case FUNCTION:
                        busyMessage = BUSY_FUNCTION_MESSAGE;
                        break;
                    default:
                        throw new IllegalStateException("Unreachable");
                }
                if ("exec".equals(name) && state.isTransactionModeOn()) {
                    return abortExec(state, busyMessage);
                }
                //A data command rejected with BUSY while being queued in MULTI
                //dirties the transaction, so a later EXEC aborts (matching real
                //Redis); errorTransaction() is a no-op outside a transaction.
                state.errorTransaction();
                return Response.error(busyMessage);
            }
            try {
                Thread.sleep(BUSY_POLL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Response.SKIP;
            }
        }
        return null;
    }

    /**
     * When real Redis rejects EXEC itself (bad arity, BUSY, ...) it does not
     * merely dirty the transaction: it discards it on the spot and reports the
     * abort naming the cause. (Mirrors the ERRORED branch of Exec, minus the
     * generic message.)
     */
    private static Slice abortExec(OperationExecutorState state, String cause) {
        state.transactionMode(false);
        state.tx().clear();
        return Response.error("EXECABORT Transaction discarded because of: " + cause);
    }

    private static String withoutErrPrefix(String message) {
        return message.startsWith("ERR ") ? message.substring("ERR ".length()) : message;
    }

    /**
     * Break the connection (imitate Redis shutdown).
     * @param state  state Executor state
     */
    public static Slice breakConnection(OperationExecutorState state) {
        state.owner().close();
        return Response.SKIP;
    }

    private static Slice functionStats(RedisBase base, ScriptingManager scripting) {
        Map<String, LibraryInfo> libraries = base.getLuaLibraries();
        ScriptingManager.RunningFunctionInfo functionInfo = scripting.getRunningFunctionInfo();
        return array(
                bulkString(Slice.create("running_script")),
                functionInfo != null ?
                        array(
                                bulkString(Slice.create("name")),
                                bulkString(Slice.create(functionInfo.getInvokingFunction())),
                                bulkString(Slice.create("command")),
                                array(functionInfo.getInvokingCommand().stream().map(Response::bulkString).collect(Collectors.toList())),
                                bulkString(Slice.create("duration_ms")),
                                integer(Duration.ofNanos(System.nanoTime() - functionInfo.getStartNanos()).toMillis())
                        )
                        : Response.NULL,

                bulkString(Slice.create("engines")),
                array(
                        bulkString(Slice.create("LUA")),
                        array(
                                bulkString(Slice.create("libraries_count")),
                                integer(libraries.size()),
                                bulkString(Slice.create("functions_count")),
                                integer(libraries.values().stream().mapToLong(libraryInfo -> libraryInfo.getFunctionNames().size()).sum())
                        )
                )
        );
    }
}

package com.github.fppt.jedismock.operations.transactions;

import com.github.fppt.jedismock.operations.RedisCommand;
import com.github.fppt.jedismock.operations.RedisOperation;
import com.github.fppt.jedismock.server.Response;
import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.exception.ArgumentException;
import com.github.fppt.jedismock.exception.WrongValueTypeException;
import com.github.fppt.jedismock.storage.OperationExecutorState;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.stream.Collectors;

import static com.github.fppt.jedismock.storage.OperationExecutorState.TransactionState.ERRORED;

@RedisCommand(value = "exec", transactional = false, arity = 1)
public class Exec implements RedisOperation {
    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(Exec.class);
    private final OperationExecutorState state;

    public Exec(OperationExecutorState state) {
        this.state = state;
    }

    @Override
    public Slice execute() {
        if (!state.isTransactionModeOn()) {
            return Response.error("ERR EXEC without MULTI");
        }

        if (state.getTransactionState() == ERRORED) {
            state.transactionMode(false);
            state.tx().clear();
            return Response.error("EXECABORT Transaction discarded because of previous errors.");
        }

        try {
            state.checkWatchedKeysNotExpired();
            boolean validTransaction = state.isValid();
            state.unwatch();
            state.transactionMode(false);
            if (!validTransaction) {
                return Response.NULL;
            }
            List<Slice> results = state.tx().stream().
                    map(Exec::executeQueued).
                    collect(Collectors.toList());
            return Response.array(results);
        } catch (Throwable t) {
            LOG.error("ERROR during committing transaction", t);
            return Response.NULL;
        } finally {
            state.tx().clear();
        }
    }

    /**
     * Runs one queued command. Like in Redis, a command that fails at run time
     * (wrong type, not an integer, ...) puts its error into the EXEC reply,
     * and the commands queued after it still run.
     */
    private static Slice executeQueued(RedisOperation operation) {
        try {
            return operation.execute();
        } catch (ArgumentException | IllegalArgumentException | WrongValueTypeException e) {
            return Response.error(e.getMessage());
        } catch (RuntimeException e) {
            LOG.error("Malformed request", e);
            return Response.error(e.getMessage());
        }
    }
}

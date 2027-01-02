package com.github.fppt.jedismock.operations.sets;

import com.github.fppt.jedismock.Utils;
import com.github.fppt.jedismock.datastructures.RandomSampler;
import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.operations.AbstractRedisOperation;
import com.github.fppt.jedismock.operations.RedisCommand;
import com.github.fppt.jedismock.server.Response;
import com.github.fppt.jedismock.storage.KeyspaceEvent;
import com.github.fppt.jedismock.storage.RedisBase;

import java.util.List;
import java.util.OptionalLong;
import java.util.Set;

@RedisCommand(value = "spop", arity = -2, readOnly = false)
class SPop extends AbstractRedisOperation {
    SPop(RedisBase base, List<Slice> params) {
        super(base, params);
    }

    protected Slice response() {
        List<Slice> arguments = params();
        if (arguments.size() > 2) {
            return Response.error("ERR syntax error");
        }

        boolean hasCount = arguments.size() == 2;
        long count = 1;
        if (hasCount) {
            String value = arguments.get(1).toString();
            OptionalLong parsedCount = Utils.parseRedisLong(value);
            if (!parsedCount.isPresent() || parsedCount.getAsLong() < 0) {
                return Response.error("ERR value is out of range, must be positive");
            }
            count = parsedCount.getAsLong();
        }

        Slice key = arguments.get(0);
        Set<Slice> set = getSetFromBaseOrCreateEmpty(key).getStoredData();
        if (set.isEmpty()) {
            return hasCount ? Response.EMPTY_ARRAY : Response.NULL;
        }
        if (count == 0) {
            return Response.EMPTY_ARRAY;
        }

        int sampleSize = (int) Math.min(count, set.size());
        List<Slice> removedElements = popper(set, sampleSize);

        //The set is mutated in place, so WATCHers have to be flagged explicitly
        base().markKeyModified(key);
        base().notifyKeyspaceEvent(KeyspaceEvent.SPOP, key);
        if (set.isEmpty()) {
            base().deleteValue(key);
            base().notifyKeyspaceEvent(KeyspaceEvent.DEL, key);
        }

        if (hasCount) {
            return Response.array(removedElements);
        } else {
            return removedElements.get(0);
        }
    }

    private List<Slice> popper(Set<Slice> collection, int numberToBeRemoved) {
        List<Slice> result = RandomSampler.sampleDistinct(collection, numberToBeRemoved, base().getRandom());
        for (int i = 0; i < result.size(); i++) {
            Slice member = result.get(i);
            collection.remove(member);
            result.set(i, Response.bulkString(member));
        }

        return result;
    }
}

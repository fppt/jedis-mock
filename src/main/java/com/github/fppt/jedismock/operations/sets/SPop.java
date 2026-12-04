package com.github.fppt.jedismock.operations.sets;

import com.github.fppt.jedismock.datastructures.RandomSampler;
import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.operations.AbstractRedisOperation;
import com.github.fppt.jedismock.operations.RedisCommand;
import com.github.fppt.jedismock.server.Response;
import com.github.fppt.jedismock.storage.KeyspaceEvent;
import com.github.fppt.jedismock.storage.RedisBase;

import java.util.List;
import java.util.Set;

import static com.github.fppt.jedismock.Utils.convertToInteger;

@RedisCommand(value = "spop", arity = -2, readOnly = false)
class SPop extends AbstractRedisOperation {
    SPop(RedisBase base, List<Slice> params) {
        super(base, params);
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

    protected Slice response() {
        Slice key = params().get(0);
        Set<Slice> set = getSetFromBaseOrCreateEmpty(key).getStoredData();

        int numberOfElementsToBeRemoved = params().size() > 1
                ? convertToInteger(params().get(1).toString())
                : 1;

        if (set.isEmpty()) {
            return params().size() > 1 ? Response.EMPTY_ARRAY : Response.NULL;
        }

        if (numberOfElementsToBeRemoved <= 0) {
            return Response.EMPTY_ARRAY;
        }

        List<Slice> removedElements = popper(set, numberOfElementsToBeRemoved);

        //One event per command, and only when something was actually removed:
        //SPOP key 0 modifies nothing and so is not reported
        if (!removedElements.isEmpty()) {
            base().notifyKeyspaceEvent(KeyspaceEvent.SPOP, key);
            if (set.isEmpty()) {
                base().deleteValue(key);
                base().notifyKeyspaceEvent(KeyspaceEvent.DEL, key);
            }
        }

        if (params().size() > 1) {
            return Response.array(removedElements);
        } else {
            return removedElements.get(0);
        }
    }
}

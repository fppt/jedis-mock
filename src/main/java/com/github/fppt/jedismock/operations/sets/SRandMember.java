package com.github.fppt.jedismock.operations.sets;

import com.github.fppt.jedismock.datastructures.RandomSampler;
import com.github.fppt.jedismock.datastructures.RMSet;
import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.exception.WrongValueTypeException;
import com.github.fppt.jedismock.operations.AbstractRedisOperation;
import com.github.fppt.jedismock.operations.RedisCommand;
import com.github.fppt.jedismock.server.Response;
import com.github.fppt.jedismock.storage.RedisBase;

import java.util.Collections;
import java.util.List;
import java.util.Set;

@RedisCommand(value = "srandmember", arity = -2)
public class SRandMember extends AbstractRedisOperation {
    public SRandMember(RedisBase base, List<Slice> params) {
        super(base, params);
    }

    @Override
    protected Slice response() {
        RMSet set = base().getSet(params().get(0));
        boolean hasCount = params().size() > 1;
        Set<Slice> members = set == null ? Collections.emptySet() : set.getStoredData();
        if (members.isEmpty()) {
            return hasCount ? Response.EMPTY_ARRAY : Response.NULL;
        }
        int count = 1;
        if (hasCount) {
            try {
                count = Integer.parseInt(params().get(1).toString());
            } catch (NumberFormatException e) {
                throw new WrongValueTypeException("ERR value is out of range");
            }
        }
        if (count == Integer.MIN_VALUE) {
            throw new WrongValueTypeException("ERR value is out of range");
        }
        if (count == 0) {
            return Response.EMPTY_ARRAY;
        }

        List<Slice> sample = count > 0
                ? RandomSampler.sampleDistinct(members, count, base().getRandom())
                : RandomSampler.sampleWithReplacement(members, -count, base().getRandom());
        if (!hasCount) {
            return Response.bulkString(sample.get(0));
        }
        sample.replaceAll(Response::bulkString);
        return Response.array(sample);
    }
}

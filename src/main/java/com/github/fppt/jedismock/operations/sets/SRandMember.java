package com.github.fppt.jedismock.operations.sets;

import com.github.fppt.jedismock.Utils;
import com.github.fppt.jedismock.datastructures.RMSet;
import com.github.fppt.jedismock.datastructures.RandomSampler;
import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.operations.AbstractRedisOperation;
import com.github.fppt.jedismock.operations.RedisCommand;
import com.github.fppt.jedismock.server.Response;
import com.github.fppt.jedismock.storage.RedisBase;

import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;

@RedisCommand(value = "srandmember", arity = -2)
public class SRandMember extends AbstractRedisOperation {
    private static final String COUNT_OUT_OF_RANGE = "ERR value is out of range";

    public SRandMember(RedisBase base, List<Slice> params) {
        super(base, params);
    }

    @Override
    protected Slice response() {
        List<Slice> arguments = params();
        Slice key = arguments.get(0);
        if (arguments.size() == 1) {
            return singleMemberReply(members(key));
        }
        if (arguments.size() != 2) {
            return Response.error("ERR syntax error");
        }

        String value = arguments.get(1).toString();
        long count = Utils.convertToLong(value);
        if (count == Long.MIN_VALUE) {
            return Response.error(COUNT_OUT_OF_RANGE);
        }
        return countedReply(members(key), count);
    }

    private Set<Slice> members(Slice key) {
        RMSet set = base().getSet(key);
        return set == null ? Collections.emptySet() : set.getStoredData();
    }

    private Slice singleMemberReply(Set<Slice> members) {
        if (members.isEmpty()) {
            return Response.NULL;
        }
        Slice member = RandomSampler.sampleDistinct(members, 1, base().getRandom()).get(0);
        return Response.bulkString(member);
    }

    private Slice countedReply(Set<Slice> members, long count) {
        if (members.isEmpty() || count == 0) {
            return Response.EMPTY_ARRAY;
        }
        if (count < -Integer.MAX_VALUE) {
            return Response.error(COUNT_OUT_OF_RANGE);
        }

        Random random = base().getRandom();
        List<Slice> sample;
        if (count > 0) {
            int sampleSize = (int) Math.min(count, members.size());
            sample = RandomSampler.sampleDistinct(members, sampleSize, random);
        } else {
            int sampleSize = (int) -count;
            sample = RandomSampler.sampleWithReplacement(members, sampleSize, random);
        }
        sample.replaceAll(Response::bulkString);
        return Response.array(sample);
    }
}

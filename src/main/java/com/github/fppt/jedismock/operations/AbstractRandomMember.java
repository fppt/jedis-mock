package com.github.fppt.jedismock.operations;

import com.github.fppt.jedismock.Utils;
import com.github.fppt.jedismock.datastructures.RandomSampler;
import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.server.Response;
import com.github.fppt.jedismock.storage.RedisBase;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Random;

public abstract class AbstractRandomMember<E> extends AbstractRedisOperation {
    private static final String COUNT_OUT_OF_RANGE = "ERR value is out of range";

    private final String attributeOption;

    protected AbstractRandomMember(RedisBase base, List<Slice> params, String attributeOption) {
        super(base, params);
        this.attributeOption = attributeOption;
    }

    protected abstract Collection<E> entries(Slice key);

    protected abstract Slice member(E entry);

    protected abstract Slice attribute(E entry);

    @Override
    protected final Slice response() {
        List<Slice> arguments = params();
        Slice key = arguments.get(0);
        if (arguments.size() == 1) {
            return singleMemberReply(entries(key));
        }

        long count = Utils.convertToLong(arguments.get(1).toString());
        if (count == Long.MIN_VALUE) {
            return Response.error(COUNT_OUT_OF_RANGE);
        }

        boolean withAttribute = arguments.size() > 2;
        if (withAttribute) {
            if (arguments.size() != 3 || !attributeOption.equalsIgnoreCase(arguments.get(2).toString())) {
                return Response.error("ERR syntax error");
            }
            if (Math.abs(count) > Long.MAX_VALUE / 2) {
                return Response.error(COUNT_OUT_OF_RANGE);
            }
        }

        return countedReply(entries(key), count, withAttribute);
    }

    private Slice singleMemberReply(Collection<E> entries) {
        if (entries.isEmpty()) {
            return Response.NULL;
        }
        E entry = RandomSampler.sampleDistinct(entries, 1, base().getRandom()).get(0);
        return Response.bulkString(member(entry));
    }

    private Slice countedReply(Collection<E> entries, long count, boolean withAttribute) {
        if (entries.isEmpty() || count == 0) {
            return Response.EMPTY_ARRAY;
        }

        boolean withReplacement = count < 0;
        long sampleSize = withReplacement ? -count : Math.min(count, entries.size());
        int itemsPerMember = withAttribute ? 2 : 1;
        if (sampleSize > Integer.MAX_VALUE / itemsPerMember) {
            return Response.error(COUNT_OUT_OF_RANGE);
        }

        Random random = base().getRandom();
        List<E> sample = withReplacement
                ? RandomSampler.sampleWithReplacement(entries, (int) sampleSize, random)
                : RandomSampler.sampleDistinct(entries, (int) sampleSize, random);
        return arrayReply(sample, withAttribute);
    }

    private Slice arrayReply(List<E> sample, boolean withAttribute) {
        List<Slice> reply = new ArrayList<>(sample.size() * (withAttribute ? 2 : 1));
        for (E entry : sample) {
            reply.add(Response.bulkString(member(entry)));
            if (withAttribute) {
                reply.add(Response.bulkString(attribute(entry)));
            }
        }
        return Response.array(reply);
    }
}

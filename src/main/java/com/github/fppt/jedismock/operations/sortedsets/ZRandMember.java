package com.github.fppt.jedismock.operations.sortedsets;

import com.github.fppt.jedismock.datastructures.RMZSet;
import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.datastructures.ZSetEntry;
import com.github.fppt.jedismock.operations.AbstractRandomMember;
import com.github.fppt.jedismock.operations.RedisCommand;
import com.github.fppt.jedismock.storage.RedisBase;

import java.util.Collection;
import java.util.Collections;
import java.util.List;

@RedisCommand(value = "zrandmember", arity = -2)
class ZRandMember extends AbstractRandomMember<ZSetEntry> {
    ZRandMember(RedisBase base, List<Slice> params) {
        super(base, params, "WITHSCORES");
    }

    @Override
    protected Collection<ZSetEntry> entries(Slice key) {
        RMZSet sortedSet = base().getZSet(key);
        return sortedSet == null ? Collections.emptySet() : sortedSet.entries(false);
    }

    @Override
    protected Slice member(ZSetEntry entry) {
        return entry.getValue();
    }

    @Override
    protected Slice attribute(ZSetEntry entry) {
        return AbstractByScoreOperation.scoreToSlice(entry.getScore());
    }
}

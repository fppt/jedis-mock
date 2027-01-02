package com.github.fppt.jedismock.operations.hashes;

import com.github.fppt.jedismock.datastructures.Slice;
import com.github.fppt.jedismock.operations.AbstractRandomMember;
import com.github.fppt.jedismock.operations.RedisCommand;
import com.github.fppt.jedismock.storage.RedisBase;

import java.util.Collection;
import java.util.List;
import java.util.Map;

@RedisCommand(value = "hrandfield", arity = -2)
class HRandField extends AbstractRandomMember<Map.Entry<Slice, Slice>> {
    HRandField(RedisBase base, List<Slice> params) {
        super(base, params, "WITHVALUES");
    }

    @Override
    protected Collection<Map.Entry<Slice, Slice>> entries(Slice key) {
        return base().getFieldsAndValuesReadOnly(key).entrySet();
    }

    @Override
    protected Slice member(Map.Entry<Slice, Slice> entry) {
        return entry.getKey();
    }

    @Override
    protected Slice attribute(Map.Entry<Slice, Slice> entry) {
        return entry.getValue();
    }
}

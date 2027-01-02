package com.github.fppt.jedismock.storage;

import com.github.fppt.jedismock.datastructures.RMDataStructure;
import com.github.fppt.jedismock.datastructures.RMHash;
import com.github.fppt.jedismock.datastructures.Slice;

import java.time.Clock;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class ExpiringKeyValueStorage extends ExpiringStorage {
    private final Map<Slice, RMDataStructure> values = new HashMap<>();
    private final BiConsumer<KeyspaceEvent, Slice> eventPublisher;

    /**
     * @param eventPublisher publishes the keyspace notifications this layer is
     * responsible for: {@code expired} for a passive expiry, and {@code new}
     * for a key that did not exist before a write
     */
    public ExpiringKeyValueStorage(Supplier<Clock> clockSupplier, Consumer<Slice> keyChangeNotifier,
                                   BiConsumer<KeyspaceEvent, Slice> eventPublisher) {
        super(clockSupplier, keyChangeNotifier);
        this.eventPublisher = Objects.requireNonNull(eventPublisher);
    }

    /**
     * Removes a key that has outlived its TTL. Separate from {@link #delete}
     * so that a passive expiry can be reported as an {@code expired} keyspace
     * notification rather than a {@code del}.
     */
    public void deleteExpired(Slice key) {
        delete(key);
        eventPublisher.accept(KeyspaceEvent.EXPIRED, key);
    }

    /**
     * Processes a pending passive expiry before a write, so that overwriting a
     * key whose TTL has already elapsed reports {@code expired} and then
     * counts as a creation — as it does in real Redis, where the write's key
     * lookup expires the old key first. Without this the stale entry would
     * still be present and suppress the {@code new} event.
     */
    private void expireIfOutdated(Slice key) {
        if (values.containsKey(key) && isKeyOutdated(key)) {
            deleteExpired(key);
        }
    }

    /**
     * Reports the {@code new} event if this write brings the key into
     * existence. Called before the value is stored, so that {@code new}
     * precedes the command's own event, as in real Redis.
     */
    private void publishIfNewKey(Slice key) {
        if (!values.containsKey(key)) {
            eventPublisher.accept(KeyspaceEvent.NEW, key);
        }
    }

    public Map<Slice, RMDataStructure> values() {
        return values;
    }

    Iterator<Slice> liveKeys() {
        Iterator<Map.Entry<Slice, RMDataStructure>> entries = values.entrySet().iterator();
        return Spliterators.iterator(new Spliterators.AbstractSpliterator<Slice>(values.size(), Spliterator.DISTINCT) {
            @Override
            public boolean tryAdvance(Consumer<? super Slice> action) {
                while (entries.hasNext()) {
                    Map.Entry<Slice, RMDataStructure> entry = entries.next();
                    Slice key = entry.getKey();
                    if (isKeyOutdated(key)) {
                        deleteExpiredEntry(key, entries);
                    } else if (hasLiveValue(entry.getValue())) {
                        action.accept(key);
                        return true;
                    }
                }
                return false;
            }
        });
    }

    @Override
    public void delete(Slice key) {
        clearKeyMetadata(key);
        values.remove(key);
    }

    @Override
    protected boolean keyExists(Slice key) {
        return values.containsKey(key);
    }

    public void delete(Slice key1, Slice key2) {
        keyChangeNotifier.accept(key1);
        Objects.requireNonNull(key2);

        if (!verifyKey(key1)) {
            return;
        }
        RMHash hashByKey = getRMHash(key1);
        if (!hashByKey.keyExists(key2)) {
            return;
        }
        hashByKey.delete(key2);

        if (hashByKey.isEmpty()) {
            values.remove(key1);
        }

        if (!values().containsKey(key1)) {
            super.delete(key1);
        }
    }

    @Override
    public void clear() {
        for (Slice key : values().keySet()) {
            if (!isKeyOutdated(key)) {
                keyChangeNotifier.accept(key);
            }
        }
        values().clear();
        super.clear();
    }

    public RMDataStructure getValue(Slice key) {
        if (!verifyKey(key)) {
            return null;
        }
        return values().get(key);
    }

    private boolean verifyKey(Slice key) {
        Objects.requireNonNull(key);
        if (!values().containsKey(key)) {
            return false;
        }

        if (isKeyOutdated(key)) {
            deleteExpired(key);
            return false;
        }

        RMDataStructure o = values.get(key);
        //Do not actively expire at this point, but if it's empty -- then clean it up
        if (o instanceof RMHash && ((RMHash) o).isLazilyExpired()) {
            delete(key);
            return false;
        }
        return true;
    }

    public void put(Slice key, RMDataStructure value, Long ttl) {
        keyChangeNotifier.accept(key);
        expireIfOutdated(key);
        publishIfNewKey(key);
        values().put(key, value);
        configureTTL(key, ttl);
    }

    // Put inside
    public void put(Slice key, Slice value, Long ttl) {
        keyChangeNotifier.accept(key);
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        expireIfOutdated(key);
        publishIfNewKey(key);
        values().put(key, value.extract());
        configureTTL(key, ttl);
    }

    // Put into inner RMHMap
    public void put(Slice key1, Slice key2, Slice value, Long ttl) {
        keyChangeNotifier.accept(key1);
        Objects.requireNonNull(key1);
        Objects.requireNonNull(key2);
        Objects.requireNonNull(value);
        RMHash mapByKey;

        expireIfOutdated(key1);
        if (!values.containsKey(key1)) {
            eventPublisher.accept(KeyspaceEvent.NEW, key1);
            mapByKey = new RMHash(getClockSupplier());
            values.put(key1, mapByKey);
        } else {
            mapByKey = getRMHash(key1);
        }
        mapByKey.put(key2, value);
        configureTTL(key1, null);
        mapByKey.configureTTL(key2, ttl);
    }

    /**
     * Sets the TTL of a field of the hash stored at {@code key}, flagging
     * WATCHers of {@code key} when the TTL actually changes.
     *
     * @see #notifyIfChanged
     */
    public long setHashFieldTTL(Slice key, Slice field, long ttl) {
        return notifyIfChanged(key, getRMHash(key).setTTL(field, ttl));
    }

    /**
     * Sets the deadline of a field of the hash stored at {@code key}, flagging
     * WATCHers of {@code key} when the deadline actually changes.
     *
     * @see #notifyIfChanged
     */
    public long setHashFieldDeadline(Slice key, Slice field, long deadline) {
        return notifyIfChanged(key, getRMHash(key).setDeadline(field, deadline));
    }

    /**
     * Reports a hash field TTL change against the key the caller addressed,
     * rather than against a key remembered by the {@link RMHash}: RENAME and
     * MOVE store the very same instance under a different key, so a key
     * captured when the hash was created goes stale. Only an effective change
     * counts, matching the top-level TTL commands.
     */
    private long notifyIfChanged(Slice key, long result) {
        if (result == 1) {
            keyChangeNotifier.accept(key);
        }
        return result;
    }

    private RMHash getRMHash(Slice key) {
        RMDataStructure valueByKey = values.get(key);
        if (!isHashValue(valueByKey)) {
            valueByKey.raiseTypeCastException();
        }

        return (RMHash) valueByKey;
    }

    public boolean exists(Slice slice) {
        return verifyKey(slice);
    }

    private boolean isHashValue(RMDataStructure value) {
        return value instanceof RMHash;
    }

    public Slice type(Slice key) {
        //We also check for ttl here
        if (!verifyKey(key)) {
            return Slice.create("none");
        }
        RMDataStructure valueByKey = getValue(key);

        if (valueByKey == null) {
            return Slice.create("none");
        }
        return Slice.create(valueByKey.getTypeName());
    }

    private void deleteExpiredEntry(Slice key, Iterator<?> entries) {
        clearKeyMetadata(key);
        entries.remove();
        eventPublisher.accept(KeyspaceEvent.EXPIRED, key);
    }

    private boolean hasLiveValue(RMDataStructure value) {
        return !(value instanceof RMHash) || ((RMHash) value).hasLiveFields();
    }

    private void clearKeyMetadata(Slice key) {
        keyChangeNotifier.accept(key);
        super.delete(key);
    }
}

package com.github.fppt.jedismock.datastructures;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectStreamConstants;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

public final class Slice implements Comparable<Slice>, Serializable {
    private static final long serialVersionUID = 1L;
    private static final Slice emptySlice = new Slice(new byte[0]);
    /**
     * How a Java serialization stream holding a single object starts: the stream header, then a new
     * object, then the descriptor of its class.
     */
    private static final byte[] SERIALIZED_OBJECT_HEADER = {
            (byte) (ObjectStreamConstants.STREAM_MAGIC >>> 8),
            (byte) ObjectStreamConstants.STREAM_MAGIC,
            (byte) (ObjectStreamConstants.STREAM_VERSION >>> 8),
            (byte) ObjectStreamConstants.STREAM_VERSION,
            ObjectStreamConstants.TC_OBJECT,
            ObjectStreamConstants.TC_CLASSDESC,
    };
    /**
     * The minimum length of a serialized object (which must contain the full class name).
     * Rules out random UUIDs completely as candidates for serialized data structures.
     */
    private static final int MIN_SERIALIZED_DATA_LENGTH = 24;

    private final byte[] storedData;


    private Slice(byte[] storedData) {
        Objects.requireNonNull(storedData);
        this.storedData = storedData;
    }

    public static Slice create(byte[] data) {
        return new Slice(data);
    }

    public static Slice create(String data) {
        return create(data.getBytes().clone());
    }

    public static Slice empty() {
        return emptySlice;
    }

    public byte[] data() {
        return storedData.clone();
    }

    public int length() {
        return storedData.length;
    }

    @Override
    public String toString() {
        return new String(storedData);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Slice)) return false;
        Slice other = (Slice) o;
        return Arrays.equals(this.storedData, other.storedData);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(storedData);
    }

    public int compareTo(Slice other) {
        Objects.requireNonNull(other, "other");
        int len1 = this.storedData.length;
        int len2 = other.storedData.length;
        int lim = Math.min(len1, len2);
        for (int i = 0; i < lim; i++) {
            int a = Byte.toUnsignedInt(this.storedData[i]);
            int b = Byte.toUnsignedInt(other.storedData[i]);
            if (a != b) {
                return Integer.compare(a, b);
            }
        }
        return Integer.compare(len1, len2);
    }

    /**
     * Turns a value written as a string back into a data structure, if it is one the mock serialized
     * itself (an {@link RMHyperLogLog} read with GET, say, and written back with SET); anything else
     * stays an opaque string as in Redis.
     */
    public RMDataStructure extract() {
        if (isSerializedDataStructure(storedData)) {
            try {
                ObjectInputStream objectInputStream = new ObjectInputStream(new ByteArrayInputStream(storedData));
                Object value = objectInputStream.readObject();
                if (value instanceof RMDataStructure) {
                    return (RMDataStructure) value;
                }
            } catch (IOException | ClassNotFoundException ex) {
                return RMString.create(storedData);
            }
        }
        return RMString.create(storedData);
    }

    private static boolean isSerializedDataStructure(byte[] data) {
        if (data.length < MIN_SERIALIZED_DATA_LENGTH) {
            return false;
        }
        for (int i = 0; i < SERIALIZED_OBJECT_HEADER.length; i++) {
            if (data[i] != SERIALIZED_OBJECT_HEADER[i]) {
                return false;
            }
        }
        return true;
    }

}

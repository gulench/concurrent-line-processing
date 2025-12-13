package com.example.concurrent.api;

import java.util.Objects;

/**
 * Represents a partition key for grouping related request lines.
 * Lines with the same partition key will be processed sequentially,
 * while lines with different partition keys can be processed concurrently.
 */
public final class PartitionKey {

    /**
     * Special partition key for lines that should be processed in a default
     * partition.
     * Used when the partition function returns null.
     */
    public static final PartitionKey DEFAULT = new PartitionKey("__DEFAULT__");

    private final Object key;

    private PartitionKey(Object key) {
        this.key = Objects.requireNonNull(key, "Partition key cannot be null");
    }

    /**
     * Creates a partition key from the given value.
     * If the value is null, returns the DEFAULT partition key.
     *
     * @param value the partition key value
     * @return a PartitionKey instance
     */
    public static PartitionKey of(Object value) {
        return value == null ? DEFAULT : new PartitionKey(value);
    }

    /**
     * Returns the underlying key value.
     */
    public Object getValue() {
        return key;
    }

    /**
     * Checks if this is the default partition key.
     */
    public boolean isDefault() {
        return this == DEFAULT;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        PartitionKey that = (PartitionKey) o;
        return Objects.equals(key, that.key);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key);
    }

    @Override
    public String toString() {
        return "PartitionKey{" + key + "}";
    }
}

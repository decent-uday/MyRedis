package org.udaykiran.myredis.storage;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class InMemoryStorage {

    private final ConcurrentHashMap<ByteArrayKey, Entry> store = new ConcurrentHashMap<>();

    public void set(byte[] key, byte[] value) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");

        ByteArrayKey wrappedKey = new ByteArrayKey(key);
        store.put(wrappedKey, new Entry(value));
    }

    public byte[] get(byte[] key) {
        Objects.requireNonNull(key, "key must not be null");

        ByteArrayKey wrappedKey = new ByteArrayKey(key);
        Entry entry = store.get(wrappedKey);

        if (entry == null) {
            return null;
        }
        long nowNanos = System.nanoTime();
        if (entry.isExpired(nowNanos)) {
            store.remove(wrappedKey, entry);
            return null;
        }

        byte[] storedValue = entry.value();
        return Arrays.copyOf(storedValue, storedValue.length);
    }

    public boolean delete(byte[] key) {
        Objects.requireNonNull(key, "key must not be null");

        ByteArrayKey wrappedKey = new ByteArrayKey(key);
        boolean[] deleted = new boolean[1];

        store.computeIfPresent(wrappedKey, (k, existingEntry) -> {
            long nowNanos = System.nanoTime();
            if (!existingEntry.isExpired(nowNanos)) {
                deleted[0] = true;
            }
            return null;
        });

        return deleted[0];
    }

    public boolean exists(byte[] key) {
        Objects.requireNonNull(key, "key must not be null");

        ByteArrayKey wrappedKey = new ByteArrayKey(key);
        Entry entry = store.get(wrappedKey);

        if (entry == null) {
            return false;
        }
        long nowNanos = System.nanoTime();
        if (entry.isExpired(nowNanos)) {
            store.remove(wrappedKey, entry);
            return false;
        }

        return true;
    }

    public int size() {
        store.entrySet().removeIf(entry -> entry.getValue().isExpired(System.nanoTime()));
        return store.size();
    }

    public boolean expire(byte[] key, long duration, TimeUnit unit) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(unit, "unit must not be null");

        if (duration <= 0L) {
            return delete(key);
        }

        long maxDuration = unit.convert(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
        if (duration > maxDuration) {
            throw new ArithmeticException("Expiration duration overflows maximum monotonic range");
        }

        long durationNanos = unit.toNanos(duration);
        ByteArrayKey wrappedKey = new ByteArrayKey(key);
        boolean[] updated = new boolean[1];

        store.computeIfPresent(wrappedKey, (k, existingEntry) -> {
            long nowNanos = System.nanoTime();
            if (existingEntry.isExpired(nowNanos)) {
                return null;
            }
            updated[0] = true;
            long expiresAtNanos = nowNanos + durationNanos;
            return new Entry(existingEntry.value(), expiresAtNanos);
        });

        return updated[0];
    }

    public long ttlMillis(byte[] key) {
        Objects.requireNonNull(key, "key must not be null");

        ByteArrayKey wrappedKey = new ByteArrayKey(key);
        Entry entry = store.get(wrappedKey);

        if (entry == null) {
            return -2L;
        }
        long nowNanos = System.nanoTime();
        if (entry.isExpired(nowNanos)) {
            store.remove(wrappedKey, entry);
            return -2L;
        }

        Long expiresAtNanos = entry.expiresAtNanos();
        if (expiresAtNanos == null) {
            return -1L;
        }

        long remainingNanos = expiresAtNanos - nowNanos;
        if (remainingNanos <= 0L) {
            return 0L;
        }
        return TimeUnit.NANOSECONDS.toMillis(remainingNanos);
    }

    public boolean persist(byte[] key) {
        Objects.requireNonNull(key, "key must not be null");

        ByteArrayKey wrappedKey = new ByteArrayKey(key);
        boolean[] persisted = new boolean[1];

        store.computeIfPresent(wrappedKey, (k, existingEntry) -> {
            long nowNanos = System.nanoTime();
            if (existingEntry.isExpired(nowNanos)) {
                return null;
            }
            if (existingEntry.expiresAtNanos() == null) {
                return existingEntry;
            }
            persisted[0] = true;
            return new Entry(existingEntry.value(), null);
        });

        return persisted[0];
    }

    public long increment(byte[] key) {
        return updateIntegerValue(key, 1L);
    }

    public long decrement(byte[] key) {
        return updateIntegerValue(key, -1L);
    }

    private long updateIntegerValue(byte[] key, long delta) {
        Objects.requireNonNull(key, "key must not be null");

        ByteArrayKey wrappedKey = new ByteArrayKey(key);
        long[] updatedHolder = new long[1];

        store.compute(wrappedKey, (k, existingEntry) -> {
            long nowNanos = System.nanoTime();
            long currentValue = 0L;
            Long preservedExpirationNanos = null;

            if (existingEntry != null && !existingEntry.isExpired(nowNanos)) {
                String textValue = new String(existingEntry.value(), StandardCharsets.US_ASCII);
                currentValue = Long.parseLong(textValue);
                preservedExpirationNanos = existingEntry.expiresAtNanos();
            }

            long updatedValue = Math.addExact(currentValue, delta);
            updatedHolder[0] = updatedValue;

            byte[] updatedBytes = Long.toString(updatedValue).getBytes(StandardCharsets.US_ASCII);
            return new Entry(updatedBytes, preservedExpirationNanos);
        });

        return updatedHolder[0];
    }

    private static final class Entry {
        private final byte[] value;
        private final Long expiresAtNanos;

        private Entry(byte[] value) {
            this(value, null);
        }

        private Entry(byte[] value, Long expiresAtNanos) {
            Objects.requireNonNull(value, "value must not be null");
            this.value = Arrays.copyOf(value, value.length);
            this.expiresAtNanos = expiresAtNanos;
        }

        private byte[] value() {
            return value;
        }

        private Long expiresAtNanos() {
            return expiresAtNanos;
        }

        private boolean isExpired(long nowNanos) {
            return expiresAtNanos != null && (nowNanos - expiresAtNanos >= 0L);
        }
    }

    private static final class ByteArrayKey {
        private final byte[] data;
        private final int hashCode;

        private ByteArrayKey(byte[] data) {
            this.data = Arrays.copyOf(data, data.length);
            this.hashCode = Arrays.hashCode(this.data);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof ByteArrayKey other)) {
                return false;
            }
            return Arrays.equals(this.data, other.data);
        }

        @Override
        public int hashCode() {
            return this.hashCode;
        }
    }
}
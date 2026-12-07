package org.udaykiran.myredis.storage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class InMemoryStorageTest {

    private InMemoryStorage storage;

    @BeforeEach
    void setUp() {
        storage = new InMemoryStorage();
    }

    @Test
    void testSetAndGet_storesAndRetrievesValue() {
        byte[] key = utf8("name");
        byte[] value = utf8("Uday");

        storage.set(key, value);

        assertEquals(1, storage.size());
        assertArrayEquals(value, storage.get(key));
    }

    @Test
    void testGetMissingKey_returnsNull() {
        assertNull(storage.get(utf8("nonexistent")));
    }

    @Test
    void testSetExistingKey_overwritesOldValue() {
        byte[] key = utf8("city");
        storage.set(key, utf8("Warangal"));
        storage.set(key, utf8("Hyderabad"));

        assertEquals(1, storage.size());
        assertEquals("Hyderabad", new String(storage.get(key), StandardCharsets.UTF_8));
    }

    @Test
    void testDeleteExistingKey_returnsTrueAndRemovesEntry() {
        byte[] key = utf8("role");
        storage.set(key, utf8("Backend Developer"));

        assertTrue(storage.delete(key));
        assertFalse(storage.exists(key));
        assertNull(storage.get(key));
        assertEquals(0, storage.size());
    }

    @Test
    void testDeleteMissingKey_returnsFalse() {
        assertFalse(storage.delete(utf8("missing")));
    }

    @Test
    void testExists_returnsTrueForPresentAndFalseForMissing() {
        byte[] key = utf8("developer");

        assertFalse(storage.exists(key));
        storage.set(key, utf8("Uday"));
        assertTrue(storage.exists(key));
    }

    @Test
    void testBinaryKeyAndValue_preservesExactBytes() {
        byte[] binaryKey = new byte[]{0x00, 0x0D, 0x0A, (byte) 0xFF, 0x10};
        byte[] binaryValue = new byte[]{(byte) 0xFE, 0x00, 0x01, 0x02, (byte) 0x80};

        storage.set(binaryKey, binaryValue);

        assertTrue(storage.exists(new byte[]{0x00, 0x0D, 0x0A, (byte) 0xFF, 0x10}));
        assertArrayEquals(binaryValue, storage.get(new byte[]{0x00, 0x0D, 0x0A, (byte) 0xFF, 0x10}));
    }

    @Test
    void testMutatingOriginalInputArrays_doesNotAffectStoredData() {
        byte[] key = utf8("user");
        byte[] value = utf8("Uday");

        storage.set(key, value);

        key[0] = 'X';
        value[0] = 'X';

        assertFalse(storage.exists(key));
        byte[] retrieved = storage.get(utf8("user"));
        assertNotNull(retrieved);
        assertEquals("Uday", new String(retrieved, StandardCharsets.UTF_8));
    }

    @Test
    void testMutatingRetrievedArray_doesNotAffectStoredData() {
        byte[] key = utf8("user");
        storage.set(key, utf8("Uday"));

        byte[] firstRead = storage.get(key);
        assertNotNull(firstRead);
        firstRead[0] = 'Z';

        byte[] secondRead = storage.get(key);
        assertNotNull(secondRead);
        assertEquals("Uday", new String(secondRead, StandardCharsets.UTF_8));
    }

    @Test
    void testEntryLifecycle_deleteAndReinsertRestoresKeyAndSize() {
        byte[] key = utf8("session:101");
        storage.set(key, utf8("first"));
        assertEquals(1, storage.size());

        assertTrue(storage.delete(key));
        assertEquals(0, storage.size());
        assertNull(storage.get(key));

        storage.set(key, utf8("second"));
        assertEquals(1, storage.size());
        assertEquals("second", new String(storage.get(key), StandardCharsets.UTF_8));
    }

    @Test
    void testMultipleEntriesAndMixedOperations_maintainConsistentStorageState() {
        storage.set(utf8("k1"), utf8("v1"));
        storage.set(utf8("k2"), utf8("10"));
        storage.set(utf8("k3"), utf8("v3"));

        assertEquals(11L, storage.increment(utf8("k2")));
        storage.set(utf8("k1"), utf8("v1-updated"));
        assertTrue(storage.delete(utf8("k3")));

        assertEquals(2, storage.size());
        assertEquals("v1-updated", new String(storage.get(utf8("k1")), StandardCharsets.UTF_8));
        assertEquals("11", new String(storage.get(utf8("k2")), StandardCharsets.US_ASCII));
        assertFalse(storage.exists(utf8("k3")));
    }

    @Test
    void testIncrementMissingKey_initializesToZeroAndReturnsOne() {
        byte[] key = utf8("newCounter");

        long result = storage.increment(key);

        assertEquals(1L, result);
        assertEquals(1, storage.size());
        assertEquals("1", new String(storage.get(key), StandardCharsets.US_ASCII));
    }

    @Test
    void testDecrementMissingKey_initializesToZeroAndReturnsMinusOne() {
        byte[] key = utf8("anotherCounter");

        long result = storage.decrement(key);

        assertEquals(-1L, result);
        assertEquals(1, storage.size());
        assertEquals("-1", new String(storage.get(key), StandardCharsets.US_ASCII));
    }

    @Test
    void testIncrementExistingValueTen_returnsEleven() {
        byte[] key = utf8("counter");
        storage.set(key, utf8("10"));

        long result = storage.increment(key);

        assertEquals(11L, result);
        assertEquals("11", new String(storage.get(key), StandardCharsets.US_ASCII));
    }

    @Test
    void testDecrementExistingValueTen_returnsNine() {
        byte[] key = utf8("counter");
        storage.set(key, utf8("10"));

        long result = storage.decrement(key);

        assertEquals(9L, result);
        assertEquals("9", new String(storage.get(key), StandardCharsets.US_ASCII));
    }

    @Test
    void testIncrementNegativeValue_returnsCorrectResult() {
        byte[] key = utf8("balance");
        storage.set(key, utf8("-5"));

        long result = storage.increment(key);

        assertEquals(-4L, result);
        assertEquals("-4", new String(storage.get(key), StandardCharsets.US_ASCII));
    }

    @Test
    void testIncrementNonNumericValue_throwsExceptionAndPreservesOriginalValue() {
        byte[] key = utf8("counter");
        storage.set(key, utf8("hello"));

        assertThrows(NumberFormatException.class, () -> storage.increment(key));
        assertEquals("hello", new String(storage.get(key), StandardCharsets.UTF_8));
    }

    @Test
    void testIncrementLongMaxValue_throwsOverflowExceptionAndPreservesOriginalValue() {
        byte[] key = utf8("maxCounter");
        String maxString = Long.toString(Long.MAX_VALUE);
        storage.set(key, utf8(maxString));

        assertThrows(ArithmeticException.class, () -> storage.increment(key));
        assertEquals(maxString, new String(storage.get(key), StandardCharsets.US_ASCII));
    }

    @Test
    void testDecrementLongMinValue_throwsOverflowExceptionAndPreservesOriginalValue() {
        byte[] key = utf8("minCounter");
        String minString = Long.toString(Long.MIN_VALUE);
        storage.set(key, utf8(minString));

        assertThrows(ArithmeticException.class, () -> storage.decrement(key));
        assertEquals(minString, new String(storage.get(key), StandardCharsets.US_ASCII));
    }

    @Test
    void testConcurrentIncrements_eightThreadsThousandIncrementsEach_noLostUpdates() throws Exception {
        byte[] key = utf8("concurrentCounter");
        int threadCount = 8;
        int incrementsPerThread = 1000;

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(threadCount);

        try {
            for (int t = 0; t < threadCount; t++) {
                futures.add(executor.submit(() -> {
                    startGate.await();
                    for (int i = 0; i < incrementsPerThread; i++) {
                        storage.increment(key);
                    }
                    return null;
                }));
            }

            startGate.countDown();

            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "Executor did not terminate cleanly");
        }

        assertEquals("8000", new String(storage.get(key), StandardCharsets.US_ASCII));
        assertEquals(1, storage.size());
    }

    @Test
    void testExpireExistingKey_assignsExpirationAndRetainsValueBeforeDeadline() {
        byte[] key = utf8("session:101");
        storage.set(key, utf8("Uday"));

        assertTrue(storage.expire(key, 5, TimeUnit.SECONDS));
        assertEquals("Uday", new String(storage.get(key), StandardCharsets.UTF_8));
        assertTrue(storage.exists(key));
    }

    @Test
    void testExpireMissingKey_returnsFalse() {
        assertFalse(storage.expire(utf8("missing:session"), 5, TimeUnit.SECONDS));
    }

    @Test
    void testTtlMillis_returnsRemainingTtlAndMinusTwoAfterExpiration() throws InterruptedException {
        byte[] key = utf8("tempKey");
        storage.set(key, utf8("val"));

        assertTrue(storage.expire(key, 300, TimeUnit.MILLISECONDS));
        long remaining = storage.ttlMillis(key);
        assertTrue(remaining > 0L && remaining <= 300L, "Expected TTL in (0, 300], got " + remaining);

        Thread.sleep(400);

        assertEquals(-2L, storage.ttlMillis(key));
        assertNull(storage.get(key));
        assertFalse(storage.exists(key));
    }

    @Test
    void testTtlMillisPersistentKey_returnsMinusOne() {
        byte[] key = utf8("persistentKey");
        storage.set(key, utf8("val"));

        assertEquals(-1L, storage.ttlMillis(key));
    }

    @Test
    void testTtlMillisMissingKey_returnsMinusTwo() {
        assertEquals(-2L, storage.ttlMillis(utf8("unknownKey")));
    }

    @Test
    void testDeleteExpiredKey_returnsFalseAndCleansEntry() throws InterruptedException {
        byte[] key = utf8("expiringDelete");
        storage.set(key, utf8("val"));
        assertTrue(storage.expire(key, 300, TimeUnit.MILLISECONDS));

        Thread.sleep(400);

        assertFalse(storage.delete(key));
        assertEquals(0, storage.size());
    }

    @Test
    void testPersistExpiringKey_removesExpirationAndPreservesValue() throws InterruptedException {
        byte[] key = utf8("persistMe");
        storage.set(key, utf8("important"));
        assertTrue(storage.expire(key, 300, TimeUnit.MILLISECONDS));

        assertTrue(storage.persist(key));
        assertEquals(-1L, storage.ttlMillis(key));
        assertFalse(storage.persist(key)); // Already persistent

        Thread.sleep(400);

        assertEquals("important", new String(storage.get(key), StandardCharsets.UTF_8));
        assertTrue(storage.exists(key));
    }

    @Test
    void testPersistMissingOrExpiredKey_returnsFalse() throws InterruptedException {
        assertFalse(storage.persist(utf8("neverExisted")));

        byte[] key = utf8("alreadyExpired");
        storage.set(key, utf8("val"));
        assertTrue(storage.expire(key, 300, TimeUnit.MILLISECONDS));

        Thread.sleep(400);

        assertFalse(storage.persist(key));
        assertEquals(-2L, storage.ttlMillis(key));
    }

    @Test
    void testSetClearsExistingExpiration() throws InterruptedException {
        byte[] key = utf8("resetTtlKey");
        storage.set(key, utf8("first"));
        assertTrue(storage.expire(key, 300, TimeUnit.MILLISECONDS));

        storage.set(key, utf8("second"));
        assertEquals(-1L, storage.ttlMillis(key));

        Thread.sleep(400);

        assertEquals("second", new String(storage.get(key), StandardCharsets.UTF_8));
    }

    @Test
    void testIncrPreservesExpiration() throws InterruptedException {
        byte[] key = utf8("incrTtlCounter");
        storage.set(key, utf8("10"));
        assertTrue(storage.expire(key, 300, TimeUnit.MILLISECONDS));

        assertEquals(11L, storage.increment(key));
        long remaining = storage.ttlMillis(key);
        assertTrue(remaining > 0L && remaining <= 300L);

        Thread.sleep(400);

        assertNull(storage.get(key));
        assertEquals(-2L, storage.ttlMillis(key));
    }

    @Test
    void testDecrPreservesExpiration() throws InterruptedException {
        byte[] key = utf8("decrTtlCounter");
        storage.set(key, utf8("10"));
        assertTrue(storage.expire(key, 300, TimeUnit.MILLISECONDS));

        assertEquals(9L, storage.decrement(key));
        long remaining = storage.ttlMillis(key);
        assertTrue(remaining > 0L && remaining <= 300L);

        Thread.sleep(400);

        assertNull(storage.get(key));
        assertEquals(-2L, storage.ttlMillis(key));
    }

    @Test
    void testExpiredCounters_behaveAsMissingKeys() throws InterruptedException {
        byte[] numericKey = utf8("expiredCounter");
        storage.set(numericKey, utf8("42"));
        assertTrue(storage.expire(numericKey, 300, TimeUnit.MILLISECONDS));

        byte[] nonNumericKey = utf8("expiredText");
        storage.set(nonNumericKey, utf8("not-a-number"));
        assertTrue(storage.expire(nonNumericKey, 300, TimeUnit.MILLISECONDS));

        Thread.sleep(400);

        assertEquals(1L, storage.increment(numericKey));
        assertEquals(-1L, storage.ttlMillis(numericKey));

        assertEquals(-1L, storage.decrement(nonNumericKey));
        assertEquals(-1L, storage.ttlMillis(nonNumericKey));
    }

    @Test
    void testSize_excludesExpiredKeys() throws InterruptedException {
        storage.set(utf8("k1"), utf8("v1"));
        storage.set(utf8("k2"), utf8("v2"));
        storage.set(utf8("k3"), utf8("v3"));

        assertTrue(storage.expire(utf8("k1"), 300, TimeUnit.MILLISECONDS));
        assertTrue(storage.expire(utf8("k2"), 300, TimeUnit.MILLISECONDS));
        assertEquals(3, storage.size());

        Thread.sleep(400);

        assertEquals(1, storage.size());
        assertTrue(storage.exists(utf8("k3")));
    }

    @Test
    void testNonPositiveExpiration_deletesExistingKeyImmediately() {
        byte[] keyZero = utf8("zeroTtl");
        storage.set(keyZero, utf8("v1"));
        assertTrue(storage.expire(keyZero, 0, TimeUnit.SECONDS));
        assertNull(storage.get(keyZero));
        assertFalse(storage.exists(keyZero));
        assertEquals(-2L, storage.ttlMillis(keyZero));

        byte[] keyNegative = utf8("negativeTtl");
        storage.set(keyNegative, utf8("v2"));
        assertTrue(storage.expire(keyNegative, -100, TimeUnit.MILLISECONDS));
        assertEquals(0, storage.size());

        assertFalse(storage.expire(utf8("missingZeroTtl"), 0, TimeUnit.SECONDS));
    }

    @Test
    void testExpireDurationOverflow_throwsArithmeticException() {
        byte[] key = utf8("overflowKey");
        storage.set(key, utf8("value"));

        assertThrows(
                ArithmeticException.class,
                () -> storage.expire(
                        key,
                        Long.MAX_VALUE,
                        TimeUnit.SECONDS
                )
        );

        assertTrue(storage.exists(key));
        assertEquals(-1L, storage.ttlMillis(key));
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
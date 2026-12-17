package com.pinterest.psc.common;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestPscUtils {
    private static final Random random = new Random();

    @BeforeEach
    void setUp() {
        PscUtils.resetIsEc2HostCache();
    }

    @AfterEach
    void tearDown() {
        PscUtils.resetIsEc2HostCache();
    }

    @Test
    void testIntByteArrayConversions() {
        assertEquals(0, PscCommon.byteArrayToInt(PscCommon.intToByteArray(0)));
        assertEquals(1, PscCommon.byteArrayToInt(PscCommon.intToByteArray(1)));
        assertEquals(-1, PscCommon.byteArrayToInt(PscCommon.intToByteArray(-1)));
        assertEquals(Integer.MAX_VALUE, PscCommon.byteArrayToInt(PscCommon.intToByteArray(Integer.MAX_VALUE)));
        assertEquals(Integer.MIN_VALUE, PscCommon.byteArrayToInt(PscCommon.intToByteArray(Integer.MIN_VALUE)));

        for (int i = 0; i < 100; ++i) {
            int num = random.nextInt();
            assertEquals(num, PscCommon.byteArrayToInt(PscCommon.intToByteArray(num)));
            assertEquals(-num, PscCommon.byteArrayToInt(PscCommon.intToByteArray(-num)));
        }
    }

    @Test
    void testLongByteArrayConversions() {
        assertEquals(0L, PscCommon.byteArrayToLong(PscCommon.longToByteArray(0L)));
        assertEquals(1L, PscCommon.byteArrayToLong(PscCommon.longToByteArray(1L)));
        assertEquals(-1L, PscCommon.byteArrayToLong(PscCommon.longToByteArray(-1L)));
        assertEquals(Long.MAX_VALUE, PscCommon.byteArrayToLong(PscCommon.longToByteArray(Long.MAX_VALUE)));
        assertEquals(Long.MIN_VALUE, PscCommon.byteArrayToLong(PscCommon.longToByteArray(Long.MIN_VALUE)));

        for (int i = 0; i < 100; ++i) {
            long num = random.nextLong();
            assertEquals(num, PscCommon.byteArrayToLong(PscCommon.longToByteArray(num)));
            assertEquals(-num, PscCommon.byteArrayToLong(PscCommon.longToByteArray(-num)));
        }
    }

    @Test
    void testIsEc2HostCachesSuccessfulDetection() {
        AtomicInteger callCount = new AtomicInteger(0);

        assertTrue(PscUtils.isEc2Host(() -> {
            callCount.incrementAndGet();
            return true;
        }));
        assertTrue(PscUtils.isEc2Host(() -> {
            callCount.incrementAndGet();
            return false;
        }));
        assertEquals(1, callCount.get());
    }

    @Test
    void testIsEc2HostDoesNotCacheFalseDetection() {
        AtomicInteger callCount = new AtomicInteger(0);

        assertFalse(PscUtils.isEc2Host(() -> {
            callCount.incrementAndGet();
            return false;
        }));
        assertFalse(PscUtils.isEc2Host(() -> {
            callCount.incrementAndGet();
            return false;
        }));
        assertEquals(2, callCount.get());

        assertTrue(PscUtils.isEc2Host(() -> {
            callCount.incrementAndGet();
            return true;
        }));
        assertTrue(PscUtils.isEc2Host(() -> {
            callCount.incrementAndGet();
            return false;
        }));
        assertEquals(3, callCount.get());
    }
}

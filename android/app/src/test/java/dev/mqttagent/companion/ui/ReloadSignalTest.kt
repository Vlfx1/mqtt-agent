package dev.mqttagent.companion.ui

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger

class ReloadSignalTest {

    @Test
    fun noRequestReturnsNull() {
        val signal = ReloadSignal()
        assertNull(signal.consume(0))
    }

    @Test
    fun consumesOnceAndIsIdempotent() {
        val signal = ReloadSignal()
        signal.requestReload(clearCache = true)
        val request = signal.consume(0)
        assertEquals(ReloadRequest(seq = 1, clearCache = true), request)
        assertNull(signal.consume(request!!.seq))
    }

    @Test
    fun clearCacheIsOrOfPendingRequests() {
        val signal = ReloadSignal()
        signal.requestReload(clearCache = true)
        signal.requestReload(clearCache = false)
        val request = signal.consume(0)!!
        assertTrue(request.clearCache)
        assertNull(signal.consume(request.seq))
    }

    @Test
    fun clearCacheFalseOnly() {
        val signal = ReloadSignal()
        signal.requestReload(clearCache = false)
        val request = signal.consume(0)!!
        assertFalse(request.clearCache)
    }

    @Test
    fun sequenceAdvancesPerRequest() {
        val signal = ReloadSignal()
        signal.requestReload(clearCache = false)
        assertEquals(1L, signal.currentSeq())
        signal.requestReload(clearCache = true)
        assertEquals(2L, signal.currentSeq())
        val request = signal.consume(1)
        assertEquals(2L, request!!.seq)
        assertTrue(request.clearCache)
    }

    @Test
    fun pendingBeforeFirstConsumeIsNotLost() {
        val signal = ReloadSignal()
        signal.requestReload(clearCache = true)
        assertEquals(ReloadRequest(seq = 1, clearCache = true), signal.consumePending())
    }

    @Test
    fun recreatedInstanceConsumesPendingOnlyOnce() {
        val signal = ReloadSignal()
        signal.requestReload(clearCache = true)
        val first = signal.consumePending()
        assertNotNull(first)
        assertNull(signal.consumePending())
        assertNull(signal.consume(first!!.seq))
    }

    @Test
    fun consumePendingMergesClearCacheAndIsIdempotent() {
        val signal = ReloadSignal()
        signal.requestReload(clearCache = true)
        signal.requestReload(clearCache = false)
        val request = signal.consumePending()!!
        assertEquals(2L, request.seq)
        assertTrue(request.clearCache)
        assertNull(signal.consumePending())
    }

    @Test
    fun concurrentConsumePendingDeliversOnce() {
        val signal = ReloadSignal()
        signal.requestReload(clearCache = true)
        val winners = AtomicInteger(0)
        val start = CountDownLatch(1)
        val done = CountDownLatch(2)
        val workers = List(2) {
            Thread {
                start.await()
                if (signal.consumePending() != null) winners.incrementAndGet()
                done.countDown()
            }
        }
        workers.forEach { it.start() }
        start.countDown()
        done.await()
        assertEquals(1, winners.get())
    }
}

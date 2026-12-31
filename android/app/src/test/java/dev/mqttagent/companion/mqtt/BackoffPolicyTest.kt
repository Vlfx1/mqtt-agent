package dev.mqttagent.companion.mqtt

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import kotlin.random.Random

class BackoffPolicyTest {
    @Test
    fun staysWithinExponentialCap() {
        val policy = BackoffPolicy(1_000L, 60_000L, Random(42))
        for (attempt in 0..20) {
            val cap = minOf(60_000L, 1_000L * (1L shl attempt.coerceAtMost(16)))
            repeat(20) {
                val delay = policy.nextDelayMs(attempt)
                assertTrue("attempt=$attempt delay=$delay cap=$cap", delay in 0..cap)
            }
        }
    }

    @Test
    fun capsAtSixtySeconds() {
        val policy = BackoffPolicy(1_000L, 60_000L, Random(7))
        repeat(50) {
            assertTrue(policy.nextDelayMs(99) <= 60_000L)
        }
    }

    @Test
    fun negativeAttemptTreatedAsFirst() {
        val policy = BackoffPolicy(1_000L, 60_000L, Random(1))
        repeat(20) {
            assertTrue(policy.nextDelayMs(-5) in 0..1_000L)
        }
    }

    @Test
    fun failedSubscriptionDoesNotResetAttemptCounter() {
        var resets = 0
        assertFalse(ReconnectReadiness.onSubscribed(false) { resets++ })
        assertEquals(0, resets)
        assertTrue(ReconnectReadiness.onSubscribed(true) { resets++ })
        assertEquals(1, resets)
    }
}

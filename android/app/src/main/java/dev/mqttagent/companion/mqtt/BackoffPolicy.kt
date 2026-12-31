package dev.mqttagent.companion.mqtt

import kotlin.random.Random

/** Exponential backoff 1 s -> 60 s with full jitter (uniform in [0, cap]). */
class BackoffPolicy internal constructor(
    private val baseMs: Long = 1_000L,
    private val maxMs: Long = 60_000L,
    private val random: Random = Random.Default,
) {
    fun nextDelayMs(attempt: Int): Long {
        val exponent = attempt.coerceIn(0, 16)
        val cap = minOf(maxMs, baseMs * (1L shl exponent))
        if (cap <= 0L) return 0L
        return random.nextLong(0L, cap + 1L)
    }
}

/**
 * A failed subscription must not reset the reconnect attempt counter, otherwise
 * a permanently deaf connection would retry every <=1 s forever.
 */
internal object ReconnectReadiness {
    fun onSubscribed(subscribed: Boolean, resetAttempt: () -> Unit): Boolean {
        if (!subscribed) return false
        resetAttempt()
        return true
    }
}

package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.IncomingAlert

sealed interface CoalescedEmit {
    data class Single(val alert: IncomingAlert) : CoalescedEmit
    data class Summary(val alert: IncomingAlert, val count: Int) : CoalescedEmit
}

/**
 * Leading-edge burst limiter: the first [threshold] alerts in a 5 s window are
 * delivered individually; the next one switches to a single summary alert whose
 * notification id is stable for the rest of that window.
 */
class BurstCoalescer internal constructor(
    private val windowMs: Long = 5_000L,
    private val threshold: Int = 3,
    private val clock: () -> Long = { System.nanoTime() / 1_000_000 },
) {
    private val lock = Any()
    private var windowStart = Long.MIN_VALUE
    private var count = 0
    private var summaryId = ""

    fun offer(alert: IncomingAlert): CoalescedEmit = synchronized(lock) {
        val now = clock()
        if (windowStart == Long.MIN_VALUE || now - windowStart > windowMs) {
            windowStart = now
            count = 0
            summaryId = "burst-$now-${alert.msgId}"
        }
        count += 1
        if (count <= threshold) {
            CoalescedEmit.Single(alert)
        } else {
            CoalescedEmit.Summary(
                alert.copy(
                    msgId = summaryId,
                    bodyPreview = "$count 条新消息，最近：${alert.sender}：${alert.bodyPreview}",
                    coalescedCount = count,
                ),
                count,
            )
        }
    }

    fun reset() = synchronized(lock) {
        windowStart = Long.MIN_VALUE
        count = 0
        summaryId = ""
    }
}

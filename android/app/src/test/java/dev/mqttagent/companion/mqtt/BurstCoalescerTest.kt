package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.IncomingAlert
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class BurstCoalescerTest {
    private var now = 1_000L
    private val coalescer = BurstCoalescer(5_000L, 3) { now }

    private fun alert(id: String) = IncomingAlert(
        msgId = id,
        namespace = "public",
        sender = "zcode-main",
        bodyPreview = "body-$id",
    )

    @Test
    fun firstThreeAreIndividualThenSummary() {
        assertTrue(coalescer.offer(alert("1")) is CoalescedEmit.Single)
        assertTrue(coalescer.offer(alert("2")) is CoalescedEmit.Single)
        assertTrue(coalescer.offer(alert("3")) is CoalescedEmit.Single)

        val fourth = coalescer.offer(alert("4")) as CoalescedEmit.Summary
        assertEquals(4, fourth.count)
        assertEquals(4, fourth.alert.coalescedCount)
        assertTrue(fourth.alert.bodyPreview.startsWith("4 条新消息"))

        val fifth = coalescer.offer(alert("5")) as CoalescedEmit.Summary
        assertEquals(5, fifth.count)
        assertEquals(fourth.alert.msgId, fifth.alert.msgId)
    }

    @Test
    fun newWindowResetsCounter() {
        repeat(4) { coalescer.offer(alert("a$it")) }
        now += 5_001
        assertTrue(coalescer.offer(alert("b")) is CoalescedEmit.Single)
    }

    @Test
    fun resetStartsFreshWindow() {
        repeat(4) { coalescer.offer(alert("x$it")) }
        coalescer.reset()
        assertTrue(coalescer.offer(alert("y")) is CoalescedEmit.Single)
    }
}

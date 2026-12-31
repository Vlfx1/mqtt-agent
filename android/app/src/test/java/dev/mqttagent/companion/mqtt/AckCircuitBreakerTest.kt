package dev.mqttagent.companion.mqtt

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/**
 * PRE-10 熔断器纯 JVM 单测 + 红锚：
 * 默认 3 次上限、短窗去重不耗次数、键含 topic+sha256(payload)、
 * 达上限终态清理/仅首次暂停、PoisonDropCounter 有界封顶，以及客户端接线静态锚。
 */
class AckCircuitBreakerTest {
    private val topic = "public/tasks/human-user/inbox"
    private val payload = """{"id":"u1","v":2}""".toByteArray()

    @Test
    fun redAnchorDefaultCapIsThreeAttemptsAndTerminalPausesOnce() {
        val breaker = AckCircuitBreaker()
        val first = breaker.onDeferred(topic, payload, 0L)
        assertEquals(AckCircuitBreaker.Action.RETRY, first.action)
        assertEquals(1, first.attempts)
        assertFalse(first.shouldPause)
        assertFalse(first.deduped)

        val second = breaker.onDeferred(topic, payload, 2_000L)
        assertEquals("第 2 次仍应 RETRY 不 ack", AckCircuitBreaker.Action.RETRY, second.action)
        assertEquals(2, second.attempts)
        assertFalse(second.shouldPause)

        val third = breaker.onDeferred(topic, payload, 4_000L)
        assertEquals("默认上限必须是 3 次，第 3 次转 TERMINAL", AckCircuitBreaker.Action.TERMINAL, third.action)
        assertEquals(3, third.attempts)
        assertTrue("达上限才触发暂停", third.shouldPause)
        assertFalse(third.deduped)

        val fourth = breaker.onDeferred(topic, payload, 6_000L)
        assertEquals("达上限后重复投递仍须终态清理", AckCircuitBreaker.Action.TERMINAL, fourth.action)
        assertEquals(3, fourth.attempts)
        assertFalse("已暂停后不得重复触发暂停", fourth.shouldPause)
    }

    @Test
    fun redAnchorShortWindowDedupesWithoutConsumingAttempts() {
        var now = 0L
        val breaker = AckCircuitBreaker(clock = { now })
        val first = breaker.onDeferred(topic, payload)
        assertEquals(1, first.attempts)
        assertFalse(first.deduped)

        now = 500L
        val dup = breaker.onDeferred(topic, payload)
        assertEquals("短窗内同包必须去重", AckCircuitBreaker.Action.RETRY, dup.action)
        assertEquals("短窗重复不得消耗尝试次数", 1, dup.attempts)
        assertTrue(dup.deduped)
        assertFalse(dup.shouldPause)

        now = 999L
        val dupEdge = breaker.onDeferred(topic, payload)
        assertEquals(1, dupEdge.attempts)
        assertTrue(dupEdge.deduped)

        now = 1_000L
        val second = breaker.onDeferred(topic, payload)
        assertEquals("窗口边界外计为下一次尝试", 2, second.attempts)
        assertFalse(second.deduped)
        assertEquals(AckCircuitBreaker.Action.RETRY, second.action)

        now = 1_500L
        assertTrue(breaker.onDeferred(topic, payload).deduped)

        now = 2_000L
        val third = breaker.onDeferred(topic, payload)
        assertEquals(AckCircuitBreaker.Action.TERMINAL, third.action)
        assertEquals(3, third.attempts)
        assertTrue(third.shouldPause)
    }

    @Test
    fun keyIsTopicPlusSha256Payload() {
        val breaker = AckCircuitBreaker()
        val key = breaker.keyFor("t", "a".toByteArray())
        assertEquals("bc6f9628ae35013a85e6690988f42959a083d5c67d20dddc7b3c41f76222d69b", key)
        assertTrue(key.matches(Regex("^[0-9a-f]{64}$")))
        assertEquals(key, breaker.keyFor("t", "a".toByteArray()))
        assertNotEquals(key, breaker.keyFor("t", "b".toByteArray()))
        assertNotEquals(key, breaker.keyFor("t2", "a".toByteArray()))
        val secretKey = breaker.keyFor("t", "secret-payload".toByteArray())
        assertFalse("键不得落明文 payload", secretKey.contains("secret"))
        assertFalse("键不得落明文 payload", secretKey.contains("payload"))
    }

    @Test
    fun distinctPayloadsAndTopicsDoNotShareAttempts() {
        val breaker = AckCircuitBreaker(clock = { 0L })
        breaker.onDeferred(topic, "a".toByteArray())
        breaker.onDeferred(topic, "a".toByteArray())
        val otherPayload = breaker.onDeferred(topic, "b".toByteArray())
        val otherTopic = breaker.onDeferred("other", "a".toByteArray())
        assertEquals("不同 payload 必须独立计数", 1, otherPayload.attempts)
        assertEquals("不同 topic 必须独立计数", 1, otherTopic.attempts)
    }

    @Test
    fun mapIsBoundedAndEntriesExpire() {
        val breaker = AckCircuitBreaker(
            dedupeWindowMs = 100L,
            entryTtlMs = 1_000L,
            maxKeys = 2,
            clock = { 0L },
        )
        breaker.onDeferred("t", "1".toByteArray(), 0L)
        breaker.onDeferred("t", "2".toByteArray(), 10L)
        breaker.onDeferred("t", "3".toByteArray(), 20L)
        assertEquals("键表必须有界", 2, breaker.size())
        val evicted = breaker.onDeferred("t", "1".toByteArray(), 30L)
        assertEquals("被淘汰键重新从第 1 次计", 1, evicted.attempts)

        val expired = breaker.onDeferred("t", "1".toByteArray(), 5_000L)
        assertEquals("TTL 过期后重置尝试计数", 1, expired.attempts)
        assertFalse(expired.deduped)
    }

    @Test
    fun poisonCounterIsBoundedAndWarnsBounded() {
        val counter = PoisonDropCounter(maxCount = 5, maxLogs = 2)
        assertEquals(1, counter.record())
        assertTrue(counter.shouldWarn(1))
        assertEquals(2, counter.record())
        assertTrue(counter.shouldWarn(2))
        assertEquals(3, counter.record())
        assertFalse(counter.shouldWarn(3))
        assertEquals(4, counter.record())
        assertFalse(counter.shouldWarn(4))
        assertEquals(5, counter.record())
        assertTrue("封顶时告警一次", counter.shouldWarn(5))
        assertEquals("计数封顶不得溢出", 5, counter.record())
        assertEquals(5, counter.record())
        counter.reset()
        assertEquals(1, counter.record())
    }

    @Test
    fun redAnchorClientRoutesStatesAndCatchThroughBreaker() {
        val src = source("src/main/java/dev/mqttagent/companion/mqtt/ReadOnlyMqttClient.kt")
        assertTrue(src.contains("EnvelopeFilter.classify(topic, message.payload, cfg)"))
        assertFalse(src.contains("EnvelopeFilter.filter(topic, message.payload, cfg)"))
        assertTrue(src.contains("EnvelopeState.Ignore -> ack = true"))
        assertTrue(src.contains("EnvelopeState.DropPoison ->"))
        assertTrue(src.contains("poisonDrops.record()"))
        assertTrue(src.contains("EnvelopeState.DeferUnknown -> ack = onDeferred(topic, message)"))
        assertTrue(src.contains("ackBreaker.onDeferred(topic, message.payload)"))
        assertTrue(src.contains("pauseAlerts(AckCircuitBreaker.UPGRADE_REQUIRED_REASON)"))
        assertTrue(src.contains("messageArrivedComplete(message.id, message.qos)"))
        val catchBody = src.substringAfter("} catch (e: Exception) {").substringBefore("} finally {")
        assertTrue("catch 异常也必须走熔断而非裸 ack=false", catchBody.contains("ack = onDeferred(topic, message)"))
        assertFalse("catch 不得直接 ack=false", catchBody.contains("ack = false"))
    }

    @Test
    fun redAnchorHelperStaysPureJvmAndPinnedToThreeAttempts() {
        // IN-13 合并回 ReadOnlyMqttClient.kt：截取 AckCircuitBreaker 起的类代码块（文件头 import 不在块内）。
        val merged = source("src/main/java/dev/mqttagent/companion/mqtt/ReadOnlyMqttClient.kt")
        val src = merged.substringAfter("internal class AckCircuitBreaker")
        assertFalse("熔断 helper 不得依赖 Android", src.contains("import android."))
        assertTrue(src.contains("maxAttempts: Int = 3"))
        assertTrue(src.contains("MessageDigest.getInstance(\"SHA-256\")"))
        assertTrue(src.contains("class PoisonDropCounter"))
    }

    private fun source(relative: String): String {
        val cwd = File(System.getProperty("user.dir") ?: ".")
        val roots = generateSequence(cwd) { it.parentFile }.take(4).toList()
        val candidates = roots.flatMap { root ->
            listOf(File(root, relative), File(root, "app/$relative"), File(root, "android/app/$relative"))
        }
        return candidates.firstOrNull { it.isFile }?.readText(Charsets.UTF_8)
            ?: error("source not found: $relative (cwd=$cwd)")
    }
}

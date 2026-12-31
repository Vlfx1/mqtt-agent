package dev.mqttagent.companion.mqtt

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/**
 * M2 red anchor: the read-only observer must never gain an application-layer
 * publish path.  This is a source scan, not a mock expectation, so a future
 * edit that adds a publish call fails the gate.
 */
class ReadOnlySourceScanTest {
    @Test
    fun mainSourcesContainNoPublishCall() {
        val root = File("src/main")
        assertTrue("测试工作目录缺少 src/main：${root.absolutePath}", root.isDirectory)
        val hits = root.walkTopDown()
            .filter { it.isFile && it.extension == "kt" }
            .flatMap { file ->
                file.readLines().withIndex()
                    .filter { (_, line) -> line.contains(".publish(") }
                    .map { (index, _) -> "${file.path}:${index + 1}" }
            }
            .toList()
        assertTrue("只读层严禁 publish 调用：$hits", hits.isEmpty())
    }

    @Test
    fun readOnlyClientExposesNoPublishApi() {
        val names = ReadOnlyMqttClient::class.java.methods
            .filterNot { it.isSynthetic }
            .map { it.name.lowercase() }
        assertFalse("ReadOnlyMqttClient 不得暴露 publish API：$names", names.any { it.contains("publish") })
    }

    @Test
    fun onConnectedResetsAttemptOnlyAfterSubscriptionSucceeds() {
        val source = File(
            "src/main/java/dev/mqttagent/companion/mqtt/ReadOnlyMqttClient.kt",
        ).readText()
        val body = source.substringAfter("private fun onConnected()")
            .substringBefore("private fun subscribeAll()")
        val policy = body.indexOf("ReconnectReadiness.onSubscribed")
        val reset = body.indexOf("attempt = 0")
        assertTrue("失败订阅不得归零退避计数（缺少 ReconnectReadiness 门）", policy >= 0)
        assertTrue("attempt = 0 必须在订阅成功门之后：$body", reset > policy)
    }
}

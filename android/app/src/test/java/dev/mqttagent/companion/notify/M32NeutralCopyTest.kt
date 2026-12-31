package dev.mqttagent.companion.notify

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/** 批 44 T3 M-32：保活/通道文案中性化，不再硬编码 human-user。 */
class M32NeutralCopyTest {
    @Test
    fun keepaliveAndAlertChannelCopyAreNeutral() {
        val service = source("src/main/java/dev/mqttagent/companion/service/KeepAliveService.kt")
        assertTrue(service.contains("\"正在监听来信\""))
        assertFalse(service.contains("human-user"))
        val channels = source("src/main/java/dev/mqttagent/companion/notify/NotificationChannels.kt")
        assertTrue(channels.contains("description = \"高优先级来信提醒\""))
        assertFalse(channels.contains("human-user"))
    }

    private fun source(relative: String): String {
        val cwd = File(System.getProperty("user.dir") ?: ".")
        val roots = generateSequence(cwd) { it.parentFile }.take(4).toList()
        val candidates = roots.flatMap { root ->
            listOf(File(root, relative), File(root, "app/$relative"), File(root, "android/app/$relative"))
        }
        return candidates.firstOrNull { it.isFile }
            ?.readText(Charsets.UTF_8)
            ?: error("source not found: $relative (cwd=$cwd)")
    }
}

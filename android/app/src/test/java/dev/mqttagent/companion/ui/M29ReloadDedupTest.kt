package dev.mqttagent.companion.ui

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/** 批 44 T3 M-29：配置保存/导入返前台单次 loadWebUi（消费挂起 reload 信号去重）。 */
class M29ReloadDedupTest {
    @Test
    fun observeConfigRevisionConsumesPendingReloadInSamePass() {
        val src = source("src/main/java/dev/mqttagent/companion/ui/MainActivity.kt")
        val observe = src.substringAfter("private fun observeConfigRevision()")
            .substringBefore("private fun observeNotificationPause()")
        assertTrue(observe.contains("WebViewReloadSignal.consumePending()"))
        assertTrue(observe.contains("loadWebUi(clearCache = pending?.clearCache ?: true)"))
        assertFalse(observe.contains("loadWebUi(clearCache = true)"))
        val apply = src.substringAfter("private fun applyPendingReloads()")
            .substringBefore("private fun handleIntent")
        assertTrue(apply.contains("WebViewReloadSignal.consumePending()"))
        assertTrue(apply.contains("if (revision != observedRevision)"))
        assertTrue(src.contains("WebViewReloadSignal.consumePending()"))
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

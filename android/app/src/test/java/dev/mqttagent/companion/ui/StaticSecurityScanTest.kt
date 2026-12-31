package dev.mqttagent.companion.ui

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/**
 * 批 41 T3 静态安全红锚：
 * 这些断言让「WebView 硬化被删」「SSL 错误被 proceed」「敏感页丢 FLAG_SECURE」
 * 「JSON 导入不清剪贴板」等回退在单测层直接变红。
 */
class StaticSecurityScanTest {

    private fun mainDir(): File {
        val candidates = listOf(
            File("src/main"),
            File("app/src/main"),
            File("../app/src/main"),
        )
        return candidates.firstOrNull { it.isDirectory }
            ?: error("src/main not found from ${File(".").absolutePath}")
    }

    private fun uiFile(name: String): File =
        File(mainDir(), "java/dev/mqttagent/companion/ui/$name")

    private fun uiFiles(): List<File> =
        File(mainDir(), "java/dev/mqttagent/companion/ui")
            .listFiles()
            ?.filter { it.isFile && it.extension == "kt" }
            ?: emptyList()

    @Test
    fun mainActivityEnablesRequiredWebViewHardening() {
        val text = uiFile("MainActivity.kt").readText()
        assertTrue(text.contains("javaScriptEnabled = true"))
        assertTrue(text.contains("domStorageEnabled = true"))
        assertTrue(text.contains("WebSettings.MIXED_CONTENT_NEVER_ALLOW"))
        assertTrue(text.contains("allowFileAccess = false"))
        assertTrue(text.contains("allowContentAccess = false"))
        assertTrue(text.contains("allowUniversalAccessFromFileURLs = false"))
        assertTrue(text.contains("setWebContentsDebuggingEnabled(BuildConfig.DEBUG)"))
        assertTrue(text.contains("IMPORTANT_FOR_AUTOFILL_NO_EXCLUDE_DESCENDANTS"))
        assertTrue(text.contains("setAlgorithmicDarkeningAllowed(settings, false)"))
        assertTrue(text.contains("setAcceptThirdPartyCookies(webView, false)"))
        assertFalse(text.contains("addJavascriptInterface("))
    }

    @Test
    fun sslErrorHandlerAlwaysCancels() {
        val text = uiFile("WebViewGuard.kt").readText()
        val start = text.indexOf("override fun onReceivedSslError")
        assertTrue(start >= 0)
        val next = text.indexOf("override fun", start + 10)
        val block = text.substring(start, if (next > start) next else text.length)
        assertTrue(block.contains("handler.cancel()"))
        assertFalse(block.contains("proceed("))
        assertTrue(text.contains("RejectedExecutionException"))
    }

    @Test
    fun sensitiveScreensUseFlagSecure() {
        assertTrue(uiFile("SettingsActivity.kt").readText().contains("FLAG_SECURE"))
        assertTrue(uiFile("JsonImportDialog.kt").readText().contains("FLAG_SECURE"))
        assertTrue(uiFile("SecretPromptDialog.kt").readText().contains("FLAG_SECURE"))
    }

    @Test
    fun jsonImportClearsInputAndClipboard() {
        val text = uiFile("JsonImportDialog.kt").readText()
        assertTrue(text.contains("clearPrimaryClip"))
        assertTrue(text.contains("jsonInput.text?.clear()"))
        assertTrue(text.contains("importJsonConfig"))
        assertTrue(text.contains("FLAG_SECURE"))
    }

    @Test
    fun purePolicyHoldsVersionGateAndOriginRules() {
        val text = uiFile("WebViewPolicy.kt").readText()
        assertTrue(text.contains("MIN_MAJOR = 87"))
        assertTrue(text.contains("matchesHostPort"))
        assertTrue(text.contains("parseDeepLink"))
        assertTrue(text.contains("IDN.toASCII"))
    }

    @Test
    fun companionAppEnsuresNotificationChannels() {
        val text = File(mainDir(), "java/dev/mqttagent/companion/CompanionApp.kt").readText()
        assertTrue(text.contains("AppContainer.init(this)"))
        assertTrue(text.contains("ensureChannels"))
        assertTrue(text.contains("startService"))
    }

    @Test
    fun reloadSignalReplacesLostBroadcast() {
        val main = uiFile("MainActivity.kt").readText()
        assertTrue(main.contains("WebViewReloadSignal.consume"))
        assertFalse(main.contains("ACTION_RELOAD_WEBVIEW"))
        assertTrue(
            uiFile("SettingsActivity.kt").readText()
                .contains("WebViewReloadSignal.requestReload")
        )
    }

    @Test
    fun configSaveWritesPasswordBeforeConfig() {
        val text = uiFile("SettingsConfigForm.kt").readText()
        val passwordIndex = text.indexOf("repo.saveMqttPassword(chars)")
        val configIndex = text.indexOf("repo.saveConfig(config)")
        assertTrue(passwordIndex >= 0)
        assertTrue(configIndex > passwordIndex)
    }

    @Test
    fun certDeleteAndReloadKeepCookieCleanup() {
        val text = uiFile("SettingsCertController.kt").readText()
        assertTrue(text.contains("clearCookiesAndReload"))
        assertTrue(text.contains("removeAllCookies"))
        assertTrue(text.contains("loadCertMetadata()"))
        assertTrue(text.contains("showCertDeleteFailure"))
    }

    @Test
    fun noJsBridgeAnywhereInUi() {
        val joined = uiFiles().joinToString("\n") { it.readText() }
        assertFalse(joined.contains("addJavascriptInterface("))
    }
}

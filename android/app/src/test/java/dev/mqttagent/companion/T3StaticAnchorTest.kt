package dev.mqttagent.companion

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/**
 * 批 42 T3 静态红锚：M3 纯色矢量图标、excludeFromRecents 零写盘生命周期同步、
 * 3 项 P3 接线与版本同步。任何一项回退都在 JVM 单测层直接变红。
 */
class T3StaticAnchorTest {

    private fun source(relative: String): String {
        val cwd = File(System.getProperty("user.dir") ?: ".")
        val roots = generateSequence(cwd) { it.parentFile }.take(4).toList()
        val candidates = roots.flatMap { root ->
            listOf(
                File(root, relative),
                File(root, "app/$relative"),
                File(root, "android/app/$relative"),
            )
        }
        val file = candidates.firstOrNull { it.isFile }
            ?: error("source not found: $relative (cwd=$cwd)")
        return file.readText(Charsets.UTF_8)
    }

    @Test
    fun manifestPointsToMipmapLauncherAndRoundIcon() {
        val manifest = source("src/main/AndroidManifest.xml")
        assertTrue(manifest.contains("android:icon=\"@mipmap/ic_launcher\""))
        assertTrue(manifest.contains("android:roundIcon=\"@mipmap/ic_launcher_round\""))
        assertFalse(manifest.contains("@drawable/ic_stat_mqtt"))
    }

    @Test
    fun adaptiveIconsUseSolidColorAndThreeLayers() {
        listOf("ic_launcher", "ic_launcher_round").forEach { name ->
            val xml = source("src/main/res/mipmap-anydpi/$name.xml")
            assertTrue("$name background", xml.contains("<background android:drawable=\"@color/ic_launcher_background\""))
            assertTrue("$name foreground", xml.contains("<foreground android:drawable=\"@drawable/ic_launcher_foreground\""))
            assertTrue("$name monochrome", xml.contains("<monochrome android:drawable=\"@drawable/ic_launcher_monochrome\""))
            assertFalse("$name gradient", xml.contains("<gradient"))
        }
        val colors = source("src/main/res/values/colors.xml")
        assertTrue(colors.contains("name=\"ic_launcher_background\""))
        assertTrue(colors.contains("#161C26"))
        val night = source("src/main/res/values-night/colors.xml")
        assertFalse(night.contains("ic_launcher_background"))
        assertFalse(File(sourceRoot(), "res/mipmap-anydpi-v26").exists())
    }

    @Test
    fun vectorLayersKeepM3GeometryAndNoBitmapOrGradient() {
        val foreground = source("src/main/res/drawable/ic_launcher_foreground.xml")
        listOf("#FF4F86FF", "#FF93C5FD", "#FF22C55E", "#FF2F6FED", "#FFFFFFFF", "2.94", "4.42")
            .forEach { assertTrue("foreground missing $it", foreground.contains(it)) }
        // 人裁锁定 M3 构型的 6 个派生坐标（B0 比例 × 0.92）：连线端点 29.16/78.84、
        // 菱核顶点 40.2/67.8、白内核顶点 47.1/60.9。改比例而漏改任一坐标即必红。
        listOf("29.16", "78.84", "40.2", "67.8", "47.1", "60.9")
            .forEach { assertTrue("foreground missing M3 coord $it", foreground.contains(it)) }
        val monochrome = source("src/main/res/drawable/ic_launcher_monochrome.xml")
        assertTrue(monochrome.contains("#FFFFFFFF"))
        assertTrue(monochrome.contains("evenOdd"))
        assertFalse(monochrome.contains("ic_launcher_background"))
        val res = File(sourceRoot(), "res")
        res.walkTopDown().filter { it.isFile }.forEach { file ->
            assertFalse("PNG forbidden: ${file.name}", file.extension.equals("png", ignoreCase = true))
            if (file.extension == "xml") {
                val text = file.readText(Charsets.UTF_8)
                assertFalse("gradient forbidden: ${file.name}", text.contains("<gradient"))
                assertFalse("aapt gradient forbidden: ${file.name}", text.contains("xmlns:aapt"))
            }
        }
    }

    @Test
    fun notificationSmallIconStaysPureWhite24dp() {
        val stat = source("src/main/res/drawable/ic_stat_mqtt.xml")
        assertTrue(stat.contains("android:width=\"24dp\""))
        assertTrue(stat.contains("android:height=\"24dp\""))
        assertTrue(stat.contains("android:fillColor=\"#FFFFFFFF\""))
        assertTrue(
            stat.contains(
                "M12,2L2,12L12,22L22,12L12,2ZM12,5.8L18.2,12L12,18.2L5.8,12L12,5.8Z",
            ),
        )
        assertFalse(stat.contains("#161C26"))
    }

    @Test
    fun companionAppRegistersLifecycleSyncWithoutWritingConfig() {
        val app = source("src/main/java/dev/mqttagent/companion/CompanionApp.kt")
        listOf(
            "registerActivityLifecycleCallbacks",
            "onActivityResumed",
            "onActivityPaused",
            "loadConfig().excludeFromRecents",
            "applyExcludeFromRecents",
        ).forEach { assertTrue("CompanionApp missing $it", app.contains(it)) }
        assertFalse("CompanionApp must not saveConfig", app.contains("saveConfig"))
        assertFalse("CompanionApp must not call persisting setExcludeFromRecents", app.contains("setExcludeFromRecents"))
    }

    @Test
    fun serviceControllerApplyIsZeroWriteAndSettingsSavesOnce() {
        val controller = source("src/main/java/dev/mqttagent/companion/service/ServiceController.kt")
        val start = controller.indexOf("override fun applyExcludeFromRecents")
        assertTrue(start >= 0)
        val next = controller.indexOf("override fun", start + 10)
        val block = controller.substring(start, if (next > start) next else controller.length)
        assertTrue(block.contains("appTasks"))
        assertTrue(block.contains("task.setExcludeFromRecents(exclude)"))
        assertFalse(block.contains("saveConfig"))
        assertFalse(block.contains("loadConfig"))
        assertFalse(controller.contains("override fun setExcludeFromRecents"))

        val settings = source("src/main/java/dev/mqttagent/companion/ui/SettingsActivity.kt")
        val toggleStart = settings.indexOf("override fun onToggleExcludeRecents")
        assertTrue(toggleStart >= 0)
        val toggleNext = settings.indexOf("override fun", toggleStart + 10)
        val toggle = settings.substring(toggleStart, if (toggleNext > toggleStart) toggleNext else settings.length)
        assertTrue(toggle.contains("saveFlag { copy(excludeFromRecents = value) }"))
        assertTrue(toggle.contains("applyExcludeFromRecents(applicationContext, value)"))
        assertFalse(toggle.contains("setExcludeFromRecents"))
    }

    @Test
    fun p3AnchorsAreWired() {
        val main = source("src/main/java/dev/mqttagent/companion/ui/MainActivity.kt")
        assertTrue(main.contains("WebViewReloadSignal.consumePending()"))
        assertFalse(main.contains("appliedReloadSeq"))
        assertFalse(main.contains("WebViewReloadSignal.currentSeq"))

        val store = source("src/main/java/dev/mqttagent/companion/security/ConfigStore.kt")
        assertTrue(store.contains("check(files.read(FILE_P12) == null)"))

        val certController = source("src/main/java/dev/mqttagent/companion/ui/SettingsCertController.kt")
        assertTrue(certController.contains("CertExpiry.status(metadata.notAfterEpochMs, nowMs)"))
        val strings = source("src/main/res/values/strings.xml")
        listOf("cert_status_valid", "cert_status_expiring", "cert_status_expired")
            .forEach { assertTrue("strings missing $it", strings.contains(it)) }
    }

    @Test
    fun androidVersionIsBumped() {
        val gradle = source("build.gradle.kts")
        assertTrue(gradle.contains("versionCode = 5"))
        assertTrue(gradle.contains("versionName = \"2.0.0\""))
    }

    private fun sourceRoot(): File {
        val cwd = File(System.getProperty("user.dir") ?: ".")
        val roots = generateSequence(cwd) { it.parentFile }.take(4).toList()
        val candidates = roots.flatMap { root ->
            listOf(
                File(root, "src/main"),
                File(root, "app/src/main"),
                File(root, "android/app/src/main"),
            )
        }
        return candidates.firstOrNull { it.isDirectory }
            ?: error("src/main not found (cwd=$cwd)")
    }
}

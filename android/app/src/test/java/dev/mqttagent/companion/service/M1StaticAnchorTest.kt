package dev.mqttagent.companion.service

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/**
 * M1 red anchor: static scans of the zero-privacy accessibility contract, the
 * specialUse manifest, and the foreground-service/notification source contract.
 * Mutating any pinned attribute or permission turns this red.
 */
class M1StaticAnchorTest {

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
    fun accessibilityXmlKeepsZeroPrivacyFlagsPinned() {
        val xml = source("src/main/res/xml/accessibility_keepalive.xml")
        listOf(
            "android:canRetrieveWindowContent=\"false\"",
            "android:canPerformGestures=\"false\"",
            "android:canTakeScreenshot=\"false\"",
            "android:accessibilityEventTypes=\"typeWindowStateChanged\"",
            "android:packageNames=\"dev.mqttagent.companion\"",
            "android:isAccessibilityTool=\"false\"",
        ).forEach { assertTrue("xml missing: $it", xml.contains(it)) }
    }

    @Test
    fun accessibilityServiceSourceNeverTouchesNodeTrees() {
        val src = source(
            "src/main/java/dev/mqttagent/companion/service/KeepAliveAccessibilityService.kt",
        )
        listOf(
            "AccessibilityNodeInfo",
            "getRootInActiveWindow",
            "getSource(",
        ).forEach { assertFalse("forbidden symbol: $it", src.contains(it)) }
    }

    @Test
    fun manifestPinsSpecialUseFgsPermissionsAndBackupHardening() {
        val manifest = source("src/main/AndroidManifest.xml")
        listOf(
            "android:foregroundServiceType=\"specialUse\"",
            "PROPERTY_SPECIAL_USE_FGS_SUBTYPE",
            "android.permission.FOREGROUND_SERVICE_SPECIAL_USE",
            "android.permission.POST_NOTIFICATIONS",
            "android.permission.RECEIVE_BOOT_COMPLETED",
            "android.permission.REQUEST_IGNORE_BATTERY_OPTIMIZATIONS",
            "android.permission.BIND_ACCESSIBILITY_SERVICE",
            "android:allowBackup=\"false\"",
            "android:usesCleartextTraffic=\"false\"",
        ).forEach { assertTrue("manifest missing: $it", manifest.contains(it)) }
        listOf(
            "android.permission.SYSTEM_ALERT_WINDOW",
            "android.permission.SCHEDULE_EXACT_ALARM",
            "android.permission.USE_FULL_SCREEN_INTENT",
        ).forEach { assertFalse("forbidden permission: $it", manifest.contains(it)) }
    }

    @Test
    fun keepaliveServicePinsForegroundContractAndExceptionHandling() {
        val src = source(
            "src/main/java/dev/mqttagent/companion/service/KeepAliveService.kt",
        )
        listOf(
            "ServiceCompat.startForeground",
            "FOREGROUND_SERVICE_TYPE_SPECIAL_USE",
            "FOREGROUND_SERVICE_IMMEDIATE",
            "setOngoing(true)",
            "setOnlyAlertOnce(true)",
            "START_STICKY",
            "MissingForegroundServiceTypeException",
            "ForegroundServiceStartNotAllowedException",
            "SecurityException",
        ).forEach { assertTrue("service missing: $it", src.contains(it)) }
        assertFalse(src.contains("PARTIAL_WAKE_LOCK"))
    }

    @Test
    fun alertNotifierPinsPendingIntentAndGroupContract() {
        val src = source(
            "src/main/java/dev/mqttagent/companion/notify/AlertNotifier.kt",
        )
        listOf(
            "PendingIntent.getActivity",
            "FLAG_IMMUTABLE",
            "FLAG_UPDATE_CURRENT",
            "DEEP_LINK_SCHEME",
            "GROUP_ALERT_CHILDREN",
        ).forEach { assertTrue("notifier missing: $it", src.contains(it)) }
        assertFalse("notification trampoline is forbidden", src.contains("BroadcastReceiver"))
    }

    @Test
    fun networkWatcherPinsValidatedOnlyAndDebounce() {
        val src = source(
            "src/main/java/dev/mqttagent/companion/service/NetworkWatcher.kt",
        )
        listOf(
            "registerDefaultNetworkCallback",
            "NET_CAPABILITY_VALIDATED",
            "DEBOUNCE_MS = 400L",
            "onLost",
        ).forEach { assertTrue("watcher missing: $it", src.contains(it)) }
    }

    @Test
    fun keepaliveServicePinsForcedEngineRestartPath() {
        val service = source(
            "src/main/java/dev/mqttagent/companion/service/KeepAliveService.kt",
        )
        listOf(
            "EXTRA_FORCE_ENGINE_RESTART",
            "getBooleanExtra",
            "shouldRestartEngine",
            "activeConfig",
        ).forEach { assertTrue("service missing: $it", service.contains(it)) }
        val controller = source(
            "src/main/java/dev/mqttagent/companion/service/ServiceController.kt",
        )
        listOf(
            "EXTRA_FORCE_ENGINE_RESTART",
            "KeepAliveService.isRunning()",
        ).forEach { assertTrue("controller missing: $it", controller.contains(it)) }
    }
}

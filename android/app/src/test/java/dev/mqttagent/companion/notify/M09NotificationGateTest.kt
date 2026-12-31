package dev.mqttagent.companion.notify

import android.app.NotificationManager
import android.content.Context
import dev.mqttagent.companion.core.AlertSink
import dev.mqttagent.companion.core.IncomingAlert
import dev.mqttagent.companion.core.NotificationDispatcher
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/** 批 44 T3 M-09：通知可用性判定 / 暂停状态机 / 接口 Boolean 契约 / 关键源码锚。 */
class M09NotificationGateTest {

    @Test
    fun canDeliverRequiresAppSwitchAndActiveAlertsChannel() {
        assertFalse(NotificationGate.canDeliver(false, NotificationManager.IMPORTANCE_HIGH))
        assertFalse(NotificationGate.canDeliver(true, null))
        assertFalse(NotificationGate.canDeliver(true, NotificationManager.IMPORTANCE_NONE))
        assertTrue(NotificationGate.canDeliver(true, NotificationManager.IMPORTANCE_HIGH))
        assertTrue(NotificationGate.canDeliver(true, NotificationManager.IMPORTANCE_DEFAULT))
    }

    @Test
    fun pauseGateOnlyDisconnectsOnFirstFailureAndResumesOnceOnFalseToTrueProbe() {
        val gate = NotificationPauseGate()
        assertFalse(gate.isPaused())
        assertTrue(gate.onDeliveryResult(false))
        assertTrue(gate.isPaused())
        assertFalse("重复失败不得再次触发断开", gate.onDeliveryResult(false))
        assertFalse("暂停期间普通投递结果不自动恢复", gate.onDeliveryResult(true))
        assertTrue(gate.isPaused())
        assertFalse(gate.onResumeProbe(false))
        assertTrue("通知恢复可投递时应允许恢复一次", gate.onResumeProbe(true))
        assertFalse(gate.isPaused())
        assertFalse("无暂停态时探测不得反复重连", gate.onResumeProbe(true))
        assertTrue(gate.onDeliveryResult(false))
        gate.reset()
        assertFalse(gate.isPaused())
    }

    @Test
    fun contractsReturnBooleanDeliveryResult() {
        val onAlert = AlertSink::class.java.getMethod("onAlert", IncomingAlert::class.java)
        assertEquals(Boolean::class.javaPrimitiveType, onAlert.returnType)
        val showAlert = NotificationDispatcher::class.java.getMethod(
            "showAlert", Context::class.java, IncomingAlert::class.java,
        )
        assertEquals(Boolean::class.javaPrimitiveType, showAlert.returnType)
    }

    @Test
    fun alertNotifierChecksChannelImportanceAndReturnFalseOnSecurityException() {
        val src = source("src/main/java/dev/mqttagent/companion/notify/AlertNotifier.kt")
        assertTrue(src.contains("fun canDeliverAlerts(context: Context): Boolean"))
        assertTrue(src.contains("getNotificationChannel(RouteConstants.CHANNEL_ALERTS)"))
        assertTrue(src.contains("NotificationGate.canDeliver(appEnabled, channel?.importance)"))
        assertTrue(src.contains("override fun showAlert(context: Context, alert: IncomingAlert): Boolean"))
        assertTrue(src.contains("if (!canDeliverAlerts(context)) return false"))
        assertTrue(src.contains("return false"))
    }

    @Test
    fun engineRollsBackDedupeAndSkipsAckWhenDeliveryFails() {
        val src = source("src/main/java/dev/mqttagent/companion/mqtt/ReadOnlyMqttClient.kt")
        assertTrue(src.contains("val delivered = when (val emit = coalescer.offer(alert))"))
        assertTrue(src.contains("is CoalescedEmit.Single -> target.onAlert(emit.alert)"))
        assertTrue(src.contains("dedupe.forget(alert.msgId, origin)"))
        assertTrue(src.contains("pauseAlerts()"))
        assertTrue(src.contains("AppStateBus.updateNotificationPause(true, NotificationGate.PAUSE_REASON)"))
        assertTrue(src.contains("pauseGate.isPaused()"))
        val service = source("src/main/java/dev/mqttagent/companion/service/KeepAliveService.kt")
        assertTrue(service.contains("AlertNotifier.canDeliverAlerts(this)"))
        assertTrue(service.contains("override fun onAlert(alert: IncomingAlert): Boolean"))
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

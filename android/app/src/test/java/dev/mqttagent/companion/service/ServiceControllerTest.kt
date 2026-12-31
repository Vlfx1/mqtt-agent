package dev.mqttagent.companion.service

import android.content.pm.ServiceInfo
import android.provider.Settings
import dev.mqttagent.companion.core.AppConfig
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class ServiceControllerTest {

    @Test
    fun settingsFallbackChainKeepsChannelThenAppThenDetails() {
        assertEquals(
            listOf(
                Settings.ACTION_CHANNEL_NOTIFICATION_SETTINGS,
                Settings.ACTION_APP_NOTIFICATION_SETTINGS,
                Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
            ),
            ServiceController.settingsFallbackOrder(),
        )
    }

    @Test
    fun bootStartRequiresAutoStartConfiguredAndServiceEnabled() {
        val base = AppConfig(serverOrigin = "https://example.com", mqttUsername = "u")
        assertTrue(BootReceiver.shouldStart(base))
        assertFalse(BootReceiver.shouldStart(base.copy(autoStartOnBoot = false)))
        assertFalse(BootReceiver.shouldStart(base.copy(serviceEnabled = false)))
        assertFalse(BootReceiver.shouldStart(base.copy(serverOrigin = "")))
        assertFalse(BootReceiver.shouldStart(base.copy(mqttUsername = "")))
    }

    @Test
    fun engineStartsOnlyForConfiguredAndEnabledService() {
        val base = AppConfig(serverOrigin = "https://example.com", mqttUsername = "u")
        assertTrue(KeepAliveService.shouldStartEngine(base))
        assertFalse(KeepAliveService.shouldStartEngine(base.copy(serviceEnabled = false)))
        assertFalse(KeepAliveService.shouldStartEngine(base.copy(serverOrigin = "")))
        assertFalse(KeepAliveService.shouldStartEngine(base.copy(mqttUsername = "")))
    }

    @Test
    fun foregroundTypeIsSpecialUseOnlyOnApi34Plus() {
        assertEquals(0, KeepAliveService.foregroundTypeForSdk(33))
        assertEquals(
            ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE,
            KeepAliveService.foregroundTypeForSdk(34),
        )
        assertEquals(
            ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE,
            KeepAliveService.foregroundTypeForSdk(35),
        )
    }
}

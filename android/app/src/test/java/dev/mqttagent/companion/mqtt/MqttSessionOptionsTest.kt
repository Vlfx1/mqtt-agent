package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.AppConfig
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Test

class MqttSessionOptionsTest {
    @Test
    fun sessionFlagsMatchSpec() {
        val config = AppConfig(
            serverOrigin = "https://example.com",
            mqttUsername = "alice",
            listenNamespace = "public",
            listenAgentId = "human-user",
        )
        val password = byteArrayOf(1, 2, 3, 4)
        val options = MqttSessionOptions.build(config, password, null)

        assertFalse(options.isCleanStart)
        assertEquals(86_400L, options.sessionExpiryInterval)
        assertEquals(60, options.keepAliveInterval)
        assertFalse(options.isAutomaticReconnect)
        assertNull(options.willDestination)
        assertNull(options.willMessage)
        assertEquals("alice", options.userName)
        assertArrayEquals(password, options.password)
    }

    @Test
    fun wssUrlIsDerivedFromOrigin() {
        val config = AppConfig(serverOrigin = "https://example.com:8443")
        assertEquals("wss://example.com:8443/mqtt", config.wssUrl())
    }

    @Test
    fun clientIdPolicyRejectsForeignIds() {
        assertEquals(
            "android-notify-abcdef12",
            ClientIdPolicy.resolve("android-notify-abcdef12") { "generated" },
        )
        listOf(
            "",
            "human-user",
            "agentd-human-user",
            "android-notify-ABCDEF12",
            "android-notify-abc",
            "android-notify-abcdef12x",
            "android-notify-zzzzzzzz",
        ).forEach { raw ->
            assertEquals("generated", ClientIdPolicy.resolve(raw) { "generated" })
        }
    }
}

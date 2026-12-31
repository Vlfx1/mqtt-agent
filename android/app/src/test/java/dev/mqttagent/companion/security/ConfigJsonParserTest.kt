package dev.mqttagent.companion.security

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class ConfigJsonParserTest {
    private val full = """
        {
          "server_origin": "https://Example.com:443/",
          "webui_base_path": "mqtt-agent",
          "mqtt_ws_path": "/mqtt",
          "mqtt_username": "alice",
          "mqtt_password": "p@ss",
          "listen_ns": "public",
          "listen_agent": "human-user",
          "watch_groups": true,
          "watch_mention_all": false
        }
    """.trimIndent()

    @Test
    fun parsesWhitelistedDocument() {
        val parsed = ConfigJsonParser.parse(full).getOrThrow()
        assertEquals("https://example.com", parsed.serverOrigin)
        assertEquals("/mqtt-agent", parsed.webuiBasePath)
        assertEquals("/mqtt", parsed.mqttWsPath)
        assertEquals("alice", parsed.mqttUsername)
        assertEquals("public", parsed.listenNamespace)
        assertEquals("human-user", parsed.listenAgentId)
        assertEquals(true, parsed.watchGroups)
        assertEquals(false, parsed.watchMentionAll)
        assertEquals("p@ss", String(parsed.password!!))
    }

    @Test
    fun partialDocumentOnlyOverridesProvidedFields() {
        val parsed = ConfigJsonParser.parse("""{"mqtt_password":"x"}""").getOrThrow()
        assertNull(parsed.serverOrigin)
        assertNull(parsed.listenNamespace)
        assertEquals("x", String(parsed.password!!))
    }

    @Test
    fun rejectsUnknownAndForbiddenKeys() {
        listOf(
            """{"admin_token":"abc"}""",
            """{"p12":"AAAA"}""",
            """{"unknown":1}""",
        ).forEach { raw ->
            assertTrue("必须拒绝：$raw", ConfigJsonParser.parse(raw).isFailure)
        }
    }

    @Test
    fun rejectsOversizeAndWrongTypes() {
        assertTrue(ConfigJsonParser.parse("{\"mqtt_username\":\"" + "a".repeat(17_000) + "\"}").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"watch_groups":"yes"}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"server_origin":123}""").isFailure)
        assertTrue(ConfigJsonParser.parse("not-json").isFailure)
    }

    @Test
    fun rejectsInvalidNamespaceAndOrigin() {
        assertTrue(ConfigJsonParser.parse("""{"listen_ns":"a+b"}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"server_origin":"http://x"}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"mqtt_password":""}""").isFailure)
    }
}

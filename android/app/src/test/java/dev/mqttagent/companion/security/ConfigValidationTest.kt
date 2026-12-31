package dev.mqttagent.companion.security

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class ConfigValidationTest {
    @Test
    fun originNormalization() {
        assertEquals("https://example.com", ConfigValidation.origin("https://Example.COM").getOrThrow())
        assertEquals("https://example.com", ConfigValidation.origin("https://example.com:443/").getOrThrow())
        assertEquals("https://example.com:8443", ConfigValidation.origin("https://example.com:8443").getOrThrow())
        assertEquals("https://xn--bcher-kva.example", ConfigValidation.origin("https://bücher.example").getOrThrow())
    }

    @Test
    fun originRejectsUnsafeForms() {
        listOf(
            "http://example.com",
            "https://user:pass@example.com",
            "https://example.com/path",
            "https://example.com?x=1",
            "https://example.com#frag",
            "https://example.com:",
            "https://example.com:0",
            "https://example.com:70000",
            "https://exa mple.com",
            // IN-13 放开合法 IPv6 字面量（另见正向测试）；畸形 IPv6 仍严格拒绝：
            "https://[::1",
            "https://[zz::1]",
            "https://[::1]junk",
            "https://::1",
        ).forEach { raw ->
            assertTrue("必须拒绝：$raw", ConfigValidation.origin(raw).isFailure)
        }
    }

    @Test
    fun namespaceRejectsWildcardAndTraversal() {
        listOf("public", "a.b/c", "space_1").forEach {
            assertEquals(it, ConfigValidation.namespace(it).getOrThrow())
        }
        listOf("", "a+b", "a#b", "a b", "a/../b", "a/./b", "\$SYS", "/a", "a/", "a//b")
            .forEach { assertTrue("必须拒绝：$it", ConfigValidation.namespace(it).isFailure) }
    }

    @Test
    fun agentIdRegex() {
        listOf("human-user", "a", "android-notify-12345678", "a.b_c-1").forEach {
            assertEquals(it, ConfigValidation.agentId(it).getOrThrow())
        }
        listOf("", "Human", "-a", "a+b", "a b", "a/b", "a".repeat(65))
            .forEach { assertTrue("必须拒绝：$it", ConfigValidation.agentId(it).isFailure) }
    }

    @Test
    fun webPathRejectsTraversalAndQuery() {
        assertEquals("/mqtt", ConfigValidation.webPath("mqtt").getOrThrow())
        listOf("", "/a?b", "/a#b", "/a/../b", "/a//b", "/a b")
            .forEach { assertTrue("必须拒绝：$it", ConfigValidation.webPath(it).isFailure) }
    }
}

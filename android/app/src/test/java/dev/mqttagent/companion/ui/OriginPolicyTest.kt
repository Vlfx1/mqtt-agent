package dev.mqttagent.companion.ui

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class OriginPolicyTest {

    @Test
    fun parsesHttpsOriginAndNormalizesHostAndDefaultPort() {
        val origin = OriginPolicy.parseServerOrigin("https://Example.COM")!!
        assertEquals("https", origin.scheme)
        assertEquals("example.com", origin.host)
        assertEquals(443, origin.port)
        assertEquals("https://example.com", OriginPolicy.format(origin))
    }

    @Test
    fun preservesNonDefaultPort() {
        val origin = OriginPolicy.parseServerOrigin("https://example.com:8443")!!
        assertEquals(8443, origin.port)
        assertEquals("https://example.com:8443", OriginPolicy.format(origin))
    }

    @Test
    fun rejectsPlainHttpUserInfoQueryFragmentAndSpaces() {
        assertNull(OriginPolicy.parseServerOrigin("http://example.com"))
        assertNull(OriginPolicy.parseServerOrigin("https://user:pass@example.com"))
        assertNull(OriginPolicy.parseServerOrigin("https://example.com?x=1"))
        assertNull(OriginPolicy.parseServerOrigin("https://example.com/#/space/public"))
        assertNull(OriginPolicy.parseServerOrigin("https://exa mple.com"))
    }

    @Test
    fun rejectsServerOriginWithNonRootPath() {
        assertNull(OriginPolicy.parseServerOrigin("https://example.com/mqtt-agent"))
        assertNotNull(OriginPolicy.parseServerOrigin("https://example.com/"))
    }

    @Test
    fun sameOriginRequiresExactHostAndPort() {
        assertTrue(
            OriginPolicy.isSameOrigin(
                "https://Example.com",
                "https://example.com:443/x#/space/public",
            )
        )
        assertFalse(OriginPolicy.isSameOrigin("https://example.com", "https://example.com:8443/x"))
        assertFalse(OriginPolicy.isSameOrigin("https://example.com", "http://example.com/x"))
        assertFalse(OriginPolicy.isSameOrigin("https://example.com", "https://evil.example/x"))
    }

    @Test
    fun matchesHostPortAcceptsUppercaseAndDefaultPort() {
        val origin = OriginPolicy.parseServerOrigin("https://example.com")!!
        assertTrue(OriginPolicy.matchesHostPort(origin, "EXAMPLE.com", 443))
        assertTrue(OriginPolicy.matchesHostPort(origin, "example.com", 0))
        assertFalse(OriginPolicy.matchesHostPort(origin, "example.com", 8443))
    }

    @Test
    fun punycodeAndUnicodeHostsConverge() {
        val unicode = OriginPolicy.parseServerOrigin("https://münich.example")
        assertNotNull(unicode)
        assertEquals("xn--mnich-kva.example", unicode!!.host)
        assertTrue(
            OriginPolicy.isSameOrigin(
                "https://münich.example",
                "https://xn--mnich-kva.example/webui/",
            )
        )
    }

    @Test
    fun rejectsNullAndBlank() {
        assertNull(OriginPolicy.parseServerOrigin(null))
        assertNull(OriginPolicy.parseServerOrigin("   "))
    }
}

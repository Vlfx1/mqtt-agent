package dev.mqttagent.companion.ui

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class WebViewGateTest {

    @Test
    fun parsesMajorVersion() {
        assertEquals(87, WebViewGate.majorOf("87.0.4280.141"))
        assertEquals(100, WebViewGate.majorOf("100.1"))
        assertEquals(87, WebViewGate.majorOf("87"))
    }

    @Test
    fun rejectsUnknownVersions() {
        assertNull(WebViewGate.majorOf(null))
        assertNull(WebViewGate.majorOf(""))
        assertNull(WebViewGate.majorOf("abc"))
        assertNull(WebViewGate.majorOf("8x.1"))
    }

    @Test
    fun gateRequiresAtLeast87() {
        assertTrue(WebViewGate.isSupported("87.0"))
        assertFalse(WebViewGate.isSupported("86.0.4240.198"))
        assertTrue(WebViewGate.isSupported("140.0.7339.51"))
        assertFalse(WebViewGate.isSupported(null))
    }
}

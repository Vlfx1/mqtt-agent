package dev.mqttagent.companion.ui

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class KeyTypePolicyTest {

    @Test
    fun acceptsMatchingKeyTypes() {
        assertTrue(KeyTypePolicy.accepts(arrayOf("RSA"), "RSA"))
        assertTrue(KeyTypePolicy.accepts(arrayOf("EC"), "ECDSA"))
        assertTrue(KeyTypePolicy.accepts(arrayOf("rsa"), "RSA"))
    }

    @Test
    fun rejectsMismatch() {
        assertFalse(KeyTypePolicy.accepts(arrayOf("RSA"), "EC"))
        assertFalse(KeyTypePolicy.accepts(arrayOf("EC"), "Ed25519"))
    }

    @Test
    fun emptyKeyTypesAcceptsKnownAlgorithmsOnly() {
        assertTrue(KeyTypePolicy.accepts(null, "RSA"))
        assertTrue(KeyTypePolicy.accepts(emptyArray(), "EC"))
        assertFalse(KeyTypePolicy.accepts(null, "Ed25519"))
    }
}

package dev.mqttagent.companion.security

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class RedactorTest {
    @Test
    fun redactsUrlUserinfo() {
        val out = Redactor.redact("connect wss://alice:secret@example.com/mqtt now")
        assertFalse(out.contains("alice"))
        assertFalse(out.contains("secret"))
        assertTrue(out.contains("wss://***@example.com/mqtt"))
    }

    @Test
    fun redactsPasswordTokenAndBearer() {
        val out = Redactor.redact("password=hunter2 token: abc123 Authorization: Bearer eyJhbGciOi")
        assertFalse(out.contains("hunter2"))
        assertFalse(out.contains("abc123"))
        assertFalse(out.contains("eyJhbGciOi"))
        assertTrue(out.contains("password=***"))
    }

    @Test
    fun redactsPrivateKeyBlock() {
        val pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBg\n-----END PRIVATE KEY-----"
        val out = Redactor.redact("key=$pem end")
        assertFalse(out.contains("MIIEvQIBADANBg"))
        assertTrue(out.contains("[REDACTED_PRIVATE_KEY]"))
    }

    @Test
    fun keepsOrdinaryText() {
        assertTrue(Redactor.redact("连接断开（134）") == "连接断开（134）")
    }

    @Test
    fun throwableDetailIsRedacted() {
        val out = Redactor.throwable(IllegalStateException("password=secret at wss://u:p@host/x"))
        assertFalse(out.contains("secret"))
        assertFalse(out.contains("u:p"))
        assertTrue(out.startsWith("IllegalStateException"))
    }
}

package dev.mqttagent.companion.security

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

/** 批 44 T3 M-30：JSON 引号键（含转义引号值）脱敏。 */
class M30RedactorJsonTest {
    @Test
    fun redactsJsonQuotedKeysAndStringValues() {
        val out = Redactor.redact("""{"password":"hunter2","token":"abc123","note":"ok"}""")
        assertFalse(out.contains("hunter2"))
        assertFalse(out.contains("abc123"))
        assertTrue(out.contains("password=***"))
        assertTrue(out.contains("token=***"))
        assertTrue(out.contains("ok"))
    }

    @Test
    fun redactsJsonEscapedQuoteValues() {
        val out = Redactor.redact("""{"secret":"p@ss\"word","admin_token":"tok\"en"}""")
        assertFalse(out.contains("p@ss"))
        assertFalse(out.contains("word"))
        assertTrue(out.contains("secret=***"))
        assertTrue(out.contains("admin_token=***"))
    }

    @Test
    fun keepsOrdinaryJsonAndText() {
        assertTrue(Redactor.redact("""{"note":"hello"}""") == """{"note":"hello"}""")
        assertTrue(Redactor.redact("连接断开（134）") == "连接断开（134）")
    }
}

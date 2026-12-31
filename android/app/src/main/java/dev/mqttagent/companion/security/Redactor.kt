package dev.mqttagent.companion.security

import java.nio.ByteBuffer
import java.nio.CharBuffer

/**
 * Central redaction for anything that may end up in a log, a Toast, an error
 * detail or a status bus entry.  The rule is deny-by-default: passwords,
 * bearer tokens, private-key blocks and URL user-info never survive.
 */
object Redactor {
    private val PRIVATE_KEY_BLOCK = Regex(
        "-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----",
        RegexOption.DOT_MATCHES_ALL,
    )
    private val URL_USERINFO = Regex(
        "([a-zA-Z][a-zA-Z0-9+.-]*://)[^/@\\s]+@",
    )
    private val KEY_VALUE = Regex(
        """["']?\b(password|passwd|pwd|token|admin_token|secret)\b["']?\s*[=:]\s*("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[^\s,;&]+)""",
        RegexOption.IGNORE_CASE,
    )
    private val BEARER = Regex("(?i)\\bBearer\\s+[A-Za-z0-9._~+/=-]+")

    fun redact(text: String): String {
        if (text.isEmpty()) return text
        var out = PRIVATE_KEY_BLOCK.replace(text, "[REDACTED_PRIVATE_KEY]")
        out = URL_USERINFO.replace(out) { m -> "${m.groupValues[1]}***@" }
        out = BEARER.replace(out, "Bearer ***")
        out = KEY_VALUE.replace(out) { m -> "${m.groupValues[1]}=***" }
        return out
    }

    fun throwable(t: Throwable): String {
        val name = t.javaClass.simpleName.ifBlank { "Throwable" }
        val message = t.message?.takeIf { it.isNotBlank() } ?: ""
        return redact("$name: $message").take(300)
    }
}

/** UTF-8 char[] <-> byte[] without creating an intermediate String. */
internal fun charsToBytes(chars: CharArray): ByteArray {
    val buffer = Charsets.UTF_8.encode(CharBuffer.wrap(chars))
    val out = ByteArray(buffer.remaining())
    buffer.get(out)
    if (buffer.hasArray()) buffer.array().fill(0)
    return out
}

internal fun bytesToChars(bytes: ByteArray): CharArray {
    val buffer = Charsets.UTF_8.decode(ByteBuffer.wrap(bytes))
    val out = CharArray(buffer.remaining())
    buffer.get(out)
    if (buffer.hasArray()) buffer.array().fill('\u0000')
    return out
}

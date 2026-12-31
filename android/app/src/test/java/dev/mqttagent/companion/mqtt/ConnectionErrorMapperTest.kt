package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.TestConnCode
import org.eclipse.paho.mqttv5.common.MqttException
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import javax.net.ssl.SSLHandshakeException

class ConnectionErrorMapperTest {
    @Test
    fun networkErrors() {
        assertEquals(
            TestConnCode.NET_UNREACHABLE,
            ConnectionErrorMapper.classify(UnknownHostException("no host"), false).code,
        )
        assertEquals(
            TestConnCode.NET_UNREACHABLE,
            ConnectionErrorMapper.classify(MqttException(0, SocketTimeoutException("timeout")), false).code,
        )
    }

    @Test
    fun tlsAndClientCertificate() {
        val handshake = SSLHandshakeException("Received fatal alert: certificate_required")
        assertEquals(
            TestConnCode.CLIENT_CERT_ERROR,
            ConnectionErrorMapper.classify(handshake, hadClientCert = false).code,
        )
        assertEquals(
            TestConnCode.CLIENT_CERT_ERROR,
            ConnectionErrorMapper.classify(handshake, hadClientCert = true).code,
        )
        assertEquals(
            TestConnCode.SERVER_TLS_ERROR,
            ConnectionErrorMapper.classify(
                SSLHandshakeException("PKIX path building failed"), hadClientCert = true,
            ).code,
        )
    }

    @Test
    fun handshakeKeywordsDistinguishClientCertWhenCertPresent() {
        listOf(
            "Received fatal alert: bad_certificate",
            "Received fatal alert: certificate_required",
            "Received fatal alert: certificate_expired",
            "Received fatal alert: certificate_revoked",
            "Received fatal alert: handshake_failure",
        ).forEach { message ->
            assertEquals(
                "keyword=$message",
                TestConnCode.CLIENT_CERT_ERROR,
                ConnectionErrorMapper.classify(SSLHandshakeException(message), true).code,
            )
        }
        assertEquals(
            TestConnCode.SERVER_TLS_ERROR,
            ConnectionErrorMapper.classify(
                SSLHandshakeException("PKIX path building failed"), true,
            ).code,
        )
        assertEquals(
            TestConnCode.CLIENT_CERT_ERROR,
            ConnectionErrorMapper.classify(
                SSLHandshakeException("PKIX path building failed"), false,
            ).code,
        )
    }

    @Test
    fun authRejections() {
        listOf(4, 5, 134, 135).forEach { reason ->
            assertEquals(
                TestConnCode.AUTH_REJECTED,
                ConnectionErrorMapper.classify(MqttException(reason), true).code,
            )
        }
    }

    @Test
    fun invalidConfigAndRedaction() {
        val invalid = ConnectionErrorMapper.classify(IllegalArgumentException("bad"), false)
        assertEquals(TestConnCode.INVALID_CONFIG, invalid.code)
        assertTrue(invalid.detail.contains("IllegalArgumentException"))

        val redacted = ConnectionErrorMapper.classify(
            IllegalStateException("password=secret"), false,
        )
        assertFalse(redacted.detail.contains("secret"))
        assertFalse(redacted.ok)
    }
}

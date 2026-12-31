package dev.mqttagent.companion.security

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test
import java.nio.file.Files
import java.security.KeyStore
import java.security.cert.CertificateException
import java.security.cert.X509Certificate
import javax.net.ssl.X509TrustManager

class TlsFactoryTest {
    private fun emptyTrustStore(): KeyStore =
        KeyStore.getInstance("PKCS12").apply { load(null, null) }

    @Test
    fun parsesGeneratedCertificatePem() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val p12 = Pkcs12Fixture.create()
        val pem = Pkcs12Fixture.pemOf(p12)
        val certs = TlsFactory.parsePem(pem)
        assertEquals(1, certs.size)
    }

    @Test
    fun rejectsInvalidPem() {
        assertTrue(runCatching { TlsFactory.parsePem("") }.isFailure)
        assertTrue(runCatching { TlsFactory.parsePem("not a pem") }.isFailure)
        assertTrue(
            runCatching {
                TlsFactory.parsePem("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----")
            }.isFailure,
        )
    }

    @Test
    fun buildsKeyManagerFromPkcs12Material() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val p12 = Pkcs12Fixture.create()
        val material = Pkcs12Manager()
            .parse(p12, Pkcs12Fixture.PASSWORD.toCharArray())
            .getOrThrow()
        val factory = TlsFactory { emptyTrustStore() }
        assertNotNull(factory.keyManagers(material))
        assertNotNull(factory.createSocketFactory(material, Pkcs12Fixture.pemOf(p12)))
    }

    @Test
    fun compositeTrustManagerFallsBackToSystem() {
        val custom = object : X509TrustManager {
            override fun checkClientTrusted(chain: Array<X509Certificate>, authType: String) =
                throw CertificateException("no")
            override fun checkServerTrusted(chain: Array<X509Certificate>, authType: String) =
                throw CertificateException("custom rejected")
            override fun getAcceptedIssuers(): Array<X509Certificate> = emptyArray()
        }
        val system = object : X509TrustManager {
            override fun checkClientTrusted(chain: Array<X509Certificate>, authType: String) = Unit
            override fun checkServerTrusted(chain: Array<X509Certificate>, authType: String) = Unit
            override fun getAcceptedIssuers(): Array<X509Certificate> = emptyArray()
        }
        CompositeX509TrustManager(custom, system).checkServerTrusted(emptyArray(), "RSA")
    }
}

package dev.mqttagent.companion.security

import android.annotation.SuppressLint
import dev.mqttagent.companion.core.ClientCertMaterial
import java.io.ByteArrayInputStream
import java.net.InetAddress
import java.net.Socket
import java.security.KeyStore
import java.security.SecureRandom
import java.security.cert.CertificateException
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SNIHostName
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLSocket
import javax.net.ssl.SSLSocketFactory
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

// 安全说明（批43 T3 精确抑制）：本类是 fail-closed 复合校验——checkServerTrusted 依次
// 委托 custom（导入 .p12 的用户自签 CA）与 system 信任库，任一通过才返回；两者均失败时
// 抛出最后一次 CertificateException（绝不无条件放行）；checkClientTrusted 仅委托 system。
@SuppressLint("CustomX509TrustManager")
internal class CompositeX509TrustManager(
    private val custom: X509TrustManager?,
    private val system: X509TrustManager,
) : X509TrustManager {
    override fun checkClientTrusted(chain: Array<X509Certificate>, authType: String) =
        system.checkClientTrusted(chain, authType)

    override fun checkServerTrusted(chain: Array<X509Certificate>, authType: String) {
        var last: CertificateException? = null
        for (manager in listOfNotNull(custom, system)) {
            try {
                manager.checkServerTrusted(chain, authType)
                return
            } catch (e: CertificateException) {
                last = e
            }
        }
        throw last ?: CertificateException("无可信 CA")
    }

    override fun getAcceptedIssuers(): Array<X509Certificate> =
        (custom?.acceptedIssuers ?: emptyArray()) + system.acceptedIssuers
}

internal class HostnameVerifyingSocketFactory(
    private val delegate: SSLSocketFactory,
) : SSLSocketFactory() {
    override fun getDefaultCipherSuites(): Array<String> = delegate.defaultCipherSuites
    override fun getSupportedCipherSuites(): Array<String> = delegate.supportedCipherSuites

    override fun createSocket(): Socket = configure(delegate.createSocket(), null)

    override fun createSocket(socket: Socket, host: String, port: Int, autoClose: Boolean): Socket =
        configure(delegate.createSocket(socket, host, port, autoClose), host)

    override fun createSocket(host: String, port: Int): Socket =
        configure(delegate.createSocket(host, port), host)

    override fun createSocket(
        host: String,
        port: Int,
        localHost: InetAddress,
        localPort: Int,
    ): Socket = configure(delegate.createSocket(host, port, localHost, localPort), host)

    override fun createSocket(host: InetAddress, port: Int): Socket =
        configure(delegate.createSocket(host, port), host.hostName)

    override fun createSocket(
        address: InetAddress,
        port: Int,
        localAddress: InetAddress,
        localPort: Int,
    ): Socket = configure(delegate.createSocket(address, port, localAddress, localPort), address.hostName)

    private fun configure(socket: Socket, host: String?): Socket {
        val ssl = socket as? SSLSocket ?: return socket
        val params = ssl.sslParameters
        params.endpointIdentificationAlgorithm = "HTTPS"
        val sni = TlsFactory.sniHostFor(host)
        if (sni != null) {
            try {
                params.serverNames = listOf(SNIHostName(sni))
            } catch (_: IllegalArgumentException) {
                // 域名非法不设置 SNI；HTTPS endpoint identification 仍会校验证书。
            }
        }
        ssl.sslParameters = params
        return ssl
    }
}

/**
 * Builds the WSS socket factory: PKCS12 client KeyManager + Android system/user
 * CA store + optional user-supplied CA PEM. Hostname verification (HTTPS
 * endpoint identification, IP SAN for IP literals) is always enabled; SNI is
 * sent for DNS names only (skipped for IPv4/IPv6 IP literals per RFC 6066).
 */
class TlsFactory internal constructor(
    private val systemTrustStore: () -> KeyStore = {
        KeyStore.getInstance("AndroidCAStore").apply { load(null, null) }
    },
) {
    fun createSocketFactory(
        material: ClientCertMaterial?,
        customCaPem: String?,
        keyAlias: String = "client",
    ): SSLSocketFactory {
        val context = SSLContext.getInstance("TLS")
        context.init(keyManagers(material, keyAlias), trustManagers(customCaPem), SecureRandom())
        return HostnameVerifyingSocketFactory(context.socketFactory)
    }

    internal fun keyManagers(
        material: ClientCertMaterial?,
        keyAlias: String = "client",
    ): Array<javax.net.ssl.KeyManager>? {
        if (material == null) return null
        val store = KeyStore.getInstance("PKCS12")
        store.load(null, null)
        store.setKeyEntry(
            keyAlias,
            material.privateKey,
            charArrayOf(),
            material.certificateChain,
        )
        val factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
        factory.init(store, charArrayOf())
        return factory.keyManagers
    }

    internal fun trustManagers(customCaPem: String?): Array<X509TrustManager> {
        val system = x509TrustManager(systemTrustStore())
        val custom = customCaPem?.takeIf { it.isNotBlank() }?.let { pem ->
            val store = KeyStore.getInstance(KeyStore.getDefaultType())
            store.load(null, null)
            parsePem(pem).forEachIndexed { index, cert ->
                store.setCertificateEntry("custom-$index", cert)
            }
            x509TrustManager(store)
        }
        return arrayOf(CompositeX509TrustManager(custom, system))
    }

    private fun x509TrustManager(store: KeyStore): X509TrustManager {
        val factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
        factory.init(store)
        return factory.trustManagers.filterIsInstance<X509TrustManager>().firstOrNull()
            ?: throw IllegalStateException("系统未提供 X509TrustManager")
    }

    companion object {
        const val MAX_PEM_BYTES = 64 * 1024
        private val IPV4_LITERAL = Regex("^\\d{1,3}(\\.\\d{1,3}){3}$")

        /** RFC 6066：IP 字面量（IPv4/IPv6）不发送 SNI，返回 null；DNS 名返回规范化 SNI host。 */
        fun sniHostFor(host: String?): String? {
            val raw = host?.trim().orEmpty()
            if (raw.isEmpty()) return null
            val clean = raw.removePrefix("[").removeSuffix("]")
            if (clean.contains(':') || IPV4_LITERAL.matches(clean)) return null
            return clean.lowercase().takeIf { it.isNotEmpty() }
        }

        internal fun parsePem(pem: String): Array<X509Certificate> {
            val bytes = pem.toByteArray(Charsets.UTF_8)
            require(bytes.size <= MAX_PEM_BYTES) { "CA PEM 超过 64 KiB" }
            require(pem.contains("-----BEGIN CERTIFICATE-----")) { "CA PEM 缺少证书块" }
            val certs = CertificateFactory.getInstance("X.509")
                .generateCertificates(ByteArrayInputStream(bytes))
                .filterIsInstance<X509Certificate>()
            require(certs.isNotEmpty()) { "CA PEM 未解析出证书" }
            return certs.toTypedArray()
        }
    }
}

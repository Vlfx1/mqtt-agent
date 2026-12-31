package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.ClientCertMaterial
import dev.mqttagent.companion.core.ConfigRepository
import dev.mqttagent.companion.core.ConnectionTesterPort
import dev.mqttagent.companion.core.TestConnCode
import dev.mqttagent.companion.core.TestConnResult
import dev.mqttagent.companion.security.ConfigValidation
import dev.mqttagent.companion.security.Pkcs12Manager
import dev.mqttagent.companion.security.Redactor
import dev.mqttagent.companion.security.TlsFactory
import dev.mqttagent.companion.security.charsToBytes
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.eclipse.paho.mqttv5.client.MqttClient
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence
import org.eclipse.paho.mqttv5.common.MqttException
import org.eclipse.paho.mqttv5.common.MqttSecurityException
import java.net.ConnectException
import java.net.NoRouteToHostException
import java.net.SocketException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.security.cert.CertificateException
import java.util.UUID
import javax.net.ssl.SSLException
import javax.net.ssl.SSLHandshakeException
import javax.net.ssl.SSLPeerUnverifiedException

internal object ConnectionErrorMapper {
    fun classify(error: Throwable, hadClientCert: Boolean): TestConnResult {
        val code = when {
            error is IllegalArgumentException -> TestConnCode.INVALID_CONFIG
            error is MqttSecurityException -> TestConnCode.AUTH_REJECTED
            error is MqttException -> when (error.reasonCode) {
                4, 5, 134, 135 -> TestConnCode.AUTH_REJECTED
                else -> fromCause(error.cause, hadClientCert)
            }
            else -> fromCause(error, hadClientCert)
        }
        return TestConnResult(false, code, Redactor.throwable(error))
    }

    private fun fromCause(root: Throwable?, hadClientCert: Boolean): TestConnCode {
        var current = root
        while (current != null) {
            when (current) {
                is UnknownHostException,
                is ConnectException,
                is NoRouteToHostException,
                is SocketTimeoutException,
                is SocketException,
                -> return TestConnCode.NET_UNREACHABLE
                is SSLHandshakeException -> return if (!hadClientCert || hasClientCertHint(current)) {
                    TestConnCode.CLIENT_CERT_ERROR
                } else {
                    TestConnCode.SERVER_TLS_ERROR
                }
                is SSLPeerUnverifiedException -> return if (hadClientCert) {
                    TestConnCode.SERVER_TLS_ERROR
                } else {
                    TestConnCode.CLIENT_CERT_ERROR
                }
                is SSLException -> return TestConnCode.SERVER_TLS_ERROR
                is CertificateException -> return if (hadClientCert) {
                    TestConnCode.SERVER_TLS_ERROR
                } else {
                    TestConnCode.CLIENT_CERT_ERROR
                }
            }
            current = current.cause
        }
        return TestConnCode.ERROR
    }

    private fun hasClientCertHint(error: Throwable): Boolean {
        var current: Throwable? = error
        while (current != null) {
            val message = current.message?.lowercase() ?: ""
            if (CLIENT_CERT_HINTS.any { message.contains(it) }) return true
            current = current.cause
        }
        return false
    }

    private val CLIENT_CERT_HINTS = listOf(
        "bad_certificate",
        "certificate_required",
        "certificate_expired",
        "certificate_revoked",
        "certificate_unknown",
        "unsupported_certificate",
        "handshake_failure",
    )
}

/**
 * IN-13 第 8 项：按实例 `(instance_id, origin, 凭据模式)` 独立一次性诊断连接。
 * 临时 client id、clean start、session expiry 0、仅做订阅探测（零 publish），
 * 不污染其它实例现有长连会话；口令复制后即用即清零，详情全部经 Redactor 脱敏。
 */
class ConnectionTester internal constructor(
    private val configRepo: ConfigRepository,
    private val tlsFactory: TlsFactory = TlsFactory(),
) : ConnectionTesterPort {
    constructor(configRepo: ConfigRepository) : this(configRepo, TlsFactory())

    override suspend fun testConnection(
        config: AppConfig,
        passwordOverride: CharArray?,
    ): TestConnResult = withContext(Dispatchers.IO) {
        val instanceKey = config.instanceId.ifBlank {
            config.activeInstanceId.ifBlank { "local" }
        }
        val scopedRepo = configRepo.forInstance(instanceKey)
        val origin = try {
            val checked = ConfigValidation.origin(config.serverOrigin).getOrThrow()
            ConfigValidation.namespace(config.listenNamespace).getOrThrow()
            ConfigValidation.agentId(config.listenAgentId).getOrThrow()
            require(config.mqttUsername.isNotBlank()) { "mqttUsername 不能为空" }
            checked
        } catch (t: Throwable) {
            passwordOverride?.fill('\u0000')
            return@withContext ConnectionErrorMapper.classify(t, false)
        }
        val validated = config.copy(serverOrigin = origin, instanceId = instanceKey)

        val password = passwordOverride?.copyOf() ?: scopedRepo.getMqttPassword()
        passwordOverride?.fill('\u0000')
        if (password == null || password.isEmpty()) {
            password?.fill('\u0000')
            return@withContext TestConnResult(
                false, TestConnCode.INVALID_CONFIG, "缺少 MQTT 密码",
            )
        }
        val passwordBytes = charsToBytes(password)
        password.fill('\u0000')
        var material: ClientCertMaterial? = null
        try {
            material = scopedRepo.loadClientCertMaterial()
            val socketFactory = tlsFactory.createSocketFactory(
                material,
                scopedRepo.loadCustomCaPem(),
                Pkcs12Manager.aliasFor(instanceKey),
            )
            val options = MqttConnectionOptions().apply {
                setCleanStart(true)
                setSessionExpiryInterval(0L)
                setKeepAliveInterval(60)
                setAutomaticReconnect(false)
                setConnectionTimeout(10)
                setUserName(validated.mqttUsername)
                setPassword(passwordBytes)
                setSocketFactory(socketFactory)
                setHttpsHostnameVerificationEnabled(true)
            }
            val clientId = "android-test-" + UUID.randomUUID().toString()
                .replace("-", "").take(8)
            val client = MqttClient(validated.wssUrl(), clientId, MemoryPersistence())
            try {
                client.connect(options)
                val probeTopics = probeTopics(validated)
                var subscribedAny = false
                var lastFailure: Exception? = null
                for (topic in probeTopics) {
                    try {
                        client.subscribe(topic, 1)
                        runCatching { client.unsubscribe(topic) }
                        subscribedAny = true
                        break
                    } catch (subErr: Exception) {
                        lastFailure = subErr
                    }
                }
                if (!subscribedAny) {
                    throw (lastFailure ?: IllegalStateException("订阅测试全部失败"))
                }
                runCatching { client.disconnect() }
                TestConnResult(true, TestConnCode.OK, "连接与订阅测试成功（实例 $instanceKey）")
            } finally {
                runCatching { client.close(true) }
            }
        } catch (t: Throwable) {
            ConnectionErrorMapper.classify(t, material != null)
        } finally {
            passwordBytes.fill(0)
        }
    }

    internal fun probeTopics(config: AppConfig): List<String> {
        val all = SubscriptionPlanner.targets(config).filter { it.isCore }.map { it.topic }
        // 批 65：v2 核心订阅（allowedOrigins 空时为 v2/+ 单层通配，非空时为白名单精确目标）
        // 优先探测；过渡双订开启时再以 1.x inbox 兜底，非双订仅探测 v2。
        return if (config.dualSubscribeLegacyV1) {
            all.sortedByDescending { it.startsWith("v2/") }
        } else {
            all
        }
    }
}

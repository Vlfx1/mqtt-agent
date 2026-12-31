package dev.mqttagent.companion.core

import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.security.PrivateKey
import java.security.cert.X509Certificate

/** IN-13 单实例配置档案（非密钥字段；口令与 mTLS 证书仍存加密存储按实例隔离）。 */
data class InstanceConfig(
    val instanceId: String,
    val instanceLabel: String = "",
    val serverOrigin: String = "",
    val webuiBasePath: String = AppConfig.DEFAULT_WEBUI_BASE_PATH,
    val mqttWsPath: String = AppConfig.DEFAULT_MQTT_WS_PATH,
    val mqttUsername: String = "",
    val listenNamespace: String = AppConfig.DEFAULT_LISTEN_NAMESPACE,
    val listenAgentId: String = AppConfig.DEFAULT_LISTEN_AGENT_ID,
    val watchGroups: Boolean = true,
    val watchMentionAll: Boolean = true,
    val authMode: String = "password",
    val certAlias: String = "",
    val allowedOrigins: List<String> = emptyList(),
    val dualSubscribeLegacyV1: Boolean = true,
) {
    val isConfigured: Boolean
        get() = serverOrigin.isNotBlank() && mqttUsername.isNotBlank()

    fun webuiRootUrl(): String {
        val origin = serverOrigin.trimEnd('/')
        val base = AppConfig.normalizeWebPath(webuiBasePath, ensureTrailingSlash = true)
        return "$origin$base"
    }

    fun wssUrl(): String = AppConfig.toWssUrl(serverOrigin, mqttWsPath)

    fun toAppConfig(template: AppConfig): AppConfig = AppConfig(
        serverOrigin = serverOrigin,
        webuiBasePath = webuiBasePath,
        mqttWsPath = mqttWsPath,
        mqttUsername = mqttUsername,
        listenNamespace = listenNamespace,
        listenAgentId = listenAgentId,
        watchGroups = watchGroups,
        watchMentionAll = watchMentionAll,
        autoStartOnBoot = template.autoStartOnBoot,
        excludeFromRecents = template.excludeFromRecents,
        serviceEnabled = template.serviceEnabled,
        clientId = "",
        instanceId = instanceId,
        instanceLabel = instanceLabel,
        activeInstanceId = template.activeInstanceId,
        instances = template.instances,
        allowedOrigins = allowedOrigins,
        dualSubscribeLegacyV1 = dualSubscribeLegacyV1,
        authMode = authMode,
        configSchemaVersion = 2,
    )
}

data class AppConfig(
    val serverOrigin: String = "",
    val webuiBasePath: String = DEFAULT_WEBUI_BASE_PATH,
    val mqttWsPath: String = DEFAULT_MQTT_WS_PATH,
    val mqttUsername: String = "",
    val listenNamespace: String = DEFAULT_LISTEN_NAMESPACE,
    val listenAgentId: String = DEFAULT_LISTEN_AGENT_ID,
    val watchGroups: Boolean = true,
    val watchMentionAll: Boolean = true,
    val autoStartOnBoot: Boolean = true,
    val excludeFromRecents: Boolean = false,
    val serviceEnabled: Boolean = true,
    val clientId: String = "",
    val configRevision: Long = 0L,
    // IN-13 v2 增量字段（向后兼容默认值；v2/ 过渡双订默认开启）
    val instanceId: String = "local",
    val instanceLabel: String = "",
    val activeInstanceId: String = "",
    val instances: List<InstanceConfig> = emptyList(),
    val allowedOrigins: List<String> = emptyList(),
    val dualSubscribeLegacyV1: Boolean = true,
    val authMode: String = "password",
    val configSchemaVersion: Int = 2,
) {
    val isConfigured: Boolean
        get() = serverOrigin.isNotBlank() && mqttUsername.isNotBlank()

    fun webuiRootUrl(): String {
        val origin = serverOrigin.trimEnd('/')
        val base = normalizeWebPath(webuiBasePath, ensureTrailingSlash = true)
        return "$origin$base"
    }

    fun spaceUrl(namespace: String): String {
        val encoded = URLEncoder.encode(namespace, StandardCharsets.UTF_8.name())
            .replace("+", "%20")
            .replace("%2F", "/")
        return "${webuiRootUrl()}#/space/$encoded"
    }

    fun wssUrl(): String = toWssUrl(serverOrigin, mqttWsPath)

    fun toInstanceConfig(): InstanceConfig = InstanceConfig(
        instanceId = instanceId.ifBlank { "local" },
        instanceLabel = instanceLabel,
        serverOrigin = serverOrigin,
        webuiBasePath = webuiBasePath,
        mqttWsPath = mqttWsPath,
        mqttUsername = mqttUsername,
        listenNamespace = listenNamespace,
        listenAgentId = listenAgentId,
        watchGroups = watchGroups,
        watchMentionAll = watchMentionAll,
        authMode = authMode,
        allowedOrigins = allowedOrigins,
        dualSubscribeLegacyV1 = dualSubscribeLegacyV1,
    )

    /** 目标实例档案：优先 instances 中匹配项，缺省回落当前单实例视图。 */
    fun profileFor(targetInstanceId: String? = null): InstanceConfig {
        val wanted = targetInstanceId?.takeIf { it.isNotBlank() }
            ?: activeInstanceId.takeIf { it.isNotBlank() }
            ?: instanceId
        instances.firstOrNull { it.instanceId == wanted }?.let { return it }
        return toInstanceConfig()
    }

    fun webuiRootUrlFor(targetInstanceId: String? = null): String =
        profileFor(targetInstanceId).let { profile ->
            val origin = profile.serverOrigin.ifBlank { serverOrigin }.trimEnd('/')
            val base = normalizeWebPath(profile.webuiBasePath, ensureTrailingSlash = true)
            "$origin$base"
        }

    companion object {
        const val DEFAULT_WEBUI_BASE_PATH = "/mqtt-agent/"
        const val DEFAULT_MQTT_WS_PATH = "/mqtt"
        const val DEFAULT_LISTEN_NAMESPACE = "public"
        const val DEFAULT_LISTEN_AGENT_ID = "human-user"

        fun normalizeWebPath(raw: String, ensureTrailingSlash: Boolean): String {
            var p = raw.trim()
            if (p.isEmpty()) return "/"
            if (!p.startsWith("/")) p = "/$p"
            if (ensureTrailingSlash && !p.endsWith("/")) p = "$p/"
            if (!ensureTrailingSlash && p.length > 1) p = p.trimEnd('/')
            return p
        }

        fun toWssUrl(originRaw: String, wsPath: String): String {
            val origin = originRaw.trimEnd('/')
            val wsOrigin = when {
                origin.startsWith("https://", ignoreCase = true) -> "wss://" + origin.substring(8)
                else -> origin
            }
            val path = normalizeWebPath(wsPath, ensureTrailingSlash = false)
            return "$wsOrigin$path"
        }
    }
}

data class IncomingAlert(
    val msgId: String,
    val namespace: String,
    val sender: String,
    val senderNs: String = "",
    val room: String? = null,
    val isGroup: Boolean = false,
    val bodyPreview: String,
    val timestampIso: String = "",
    val coalescedCount: Int = 1,
    val originInstance: String = "",
    val targetSeat: String = "",
)

data class CertMetadata(
    val subject: String,
    val issuer: String,
    val notBeforeEpochMs: Long,
    val notAfterEpochMs: Long,
    val sha256Fingerprint: String,
    val keyAlgorithm: String,
)

data class ClientCertMaterial(
    val privateKey: PrivateKey,
    val certificateChain: Array<X509Certificate>,
    val metadata: CertMetadata,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ClientCertMaterial) return false
        return metadata == other.metadata &&
            privateKey == other.privateKey &&
            certificateChain.contentEquals(other.certificateChain)
    }

    override fun hashCode(): Int {
        var result = privateKey.hashCode()
        result = 31 * result + certificateChain.contentHashCode()
        result = 31 * result + metadata.hashCode()
        return result
    }
}

enum class ConnPhase {
    UNCONFIGURED,
    STOPPED,
    CONNECTING,
    CONNECTED,
    RECONNECTING,
    AUTH_ERROR,
    TLS_ERROR,
    NET_ERROR,
    ERROR,
}

data class ConnectionStatus(
    val phase: ConnPhase,
    val detail: String = "",
    val updatedAtMs: Long = System.currentTimeMillis(),
    val attempt: Int = 0,
)

enum class TestConnCode {
    OK,
    INVALID_CONFIG,
    NET_UNREACHABLE,
    SERVER_TLS_ERROR,
    CLIENT_CERT_ERROR,
    AUTH_REJECTED,
    ERROR,
}

data class TestConnResult(
    val ok: Boolean,
    val code: TestConnCode,
    val detail: String,
)

data class KeepAliveSnapshot(
    val serviceRunning: Boolean,
    val notificationsAllowed: Boolean,
    val keepAliveChannelEnabled: Boolean,
    val alertsChannelEnabled: Boolean,
    val ignoringBatteryOptimizations: Boolean,
    val accessibilityEnabled: Boolean,
    val excludeFromRecents: Boolean,
    val autoStartOnBoot: Boolean,
)

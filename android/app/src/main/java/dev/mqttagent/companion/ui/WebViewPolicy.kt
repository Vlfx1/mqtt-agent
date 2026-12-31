package dev.mqttagent.companion.ui

import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.security.ConfigValidation
import java.net.IDN
import java.net.URI
import java.net.URLDecoder
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.Locale

/**
 * 批 41 T3：WebView 纯逻辑策略（零 Android 依赖，JVM 单测直接覆盖）。
 *
 * 红线：
 * - 客户端证书只向配置的 https serverOrigin 出示（host:port 严格归一）。
 * - 系统 WebView major < 87 直接拦在原生升级引导页。
 * - 深链与 hash 编码只走本文件（v2/seat|group、兼容旧 space；#/i/<iid>/space?ns=...）。
 */
data class NormalizedOrigin(val scheme: String, val host: String, val port: Int)

object OriginPolicy {

    fun parseServerOrigin(raw: String?): NormalizedOrigin? = parse(raw, requireHttps = true, allowQuery = false)

    fun parseUrl(raw: String?): NormalizedOrigin? = parse(raw, requireHttps = false, allowQuery = true)

    private fun parse(raw: String?, requireHttps: Boolean, allowQuery: Boolean): NormalizedOrigin? {
        val text = raw?.trim().orEmpty()
        if (text.isEmpty() || text.any { it.isWhitespace() } || text.contains('\\')) return null
        val uri = try {
            URI(text)
        } catch (_: Exception) {
            return null
        }
        if (uri.rawUserInfo != null) return null
        val scheme = uri.scheme?.lowercase(Locale.ROOT) ?: return null
        if (requireHttps && scheme != "https") return null
        if (scheme != "https" && scheme != "http") return null
        if (!allowQuery && (uri.rawQuery != null || uri.rawFragment != null)) return null
        if (requireHttps) {
            val path = uri.rawPath
            if (!path.isNullOrEmpty() && path != "/") return null
        }
        val defaultPort = if (scheme == "https") 443 else 80
        var host = uri.host?.let { normalizeHost(it) }
        var port = if (uri.port > 0) uri.port else defaultPort
        if (host == null) {
            val authority = uri.rawAuthority ?: return null
            val split = splitAuthority(authority) ?: return null
            host = normalizeHost(split.first) ?: return null
            port = split.second ?: defaultPort
        }
        return NormalizedOrigin(scheme, host, port)
    }

    private fun splitAuthority(authority: String): Pair<String, Int?>? {
        if (authority.isEmpty() || authority.contains('@')) return null
        if (authority.startsWith("[")) {
            val end = authority.indexOf(']')
            if (end <= 1) return null
            val host = authority.substring(0, end + 1)
            val rest = authority.substring(end + 1)
            val port = when {
                rest.isEmpty() -> null
                rest.startsWith(":") -> rest.substring(1).toIntOrNull() ?: return null
                else -> return null
            }
            return host to port
        }
        val last = authority.lastIndexOf(':')
        if (last < 0) return authority to null
        if (authority.indexOf(':') != last) return authority to null
        val host = authority.substring(0, last)
        val port = authority.substring(last + 1).toIntOrNull() ?: return null
        return host to port
    }

    fun normalizeHost(raw: String?): String? {
        val host = raw?.trim()?.removePrefix("[")?.removeSuffix("]") ?: return null
        if (host.isEmpty()) return null
        return try {
            if (host.contains(':')) host.lowercase(Locale.ROOT)
            else IDN.toASCII(host).lowercase(Locale.ROOT)
        } catch (_: IllegalArgumentException) {
            null
        }
    }

    fun matchesHostPort(configured: NormalizedOrigin?, host: String?, port: Int): Boolean {
        if (configured == null || configured.scheme != "https") return false
        val normalizedHost = normalizeHost(host) ?: return false
        val normalizedPort = if (port > 0) port else 443
        return configured.host == normalizedHost && configured.port == normalizedPort
    }

    fun isSameOrigin(configured: NormalizedOrigin?, candidate: NormalizedOrigin?): Boolean {
        if (configured == null || candidate == null) return false
        if (configured.scheme != "https" || candidate.scheme != "https") return false
        return configured.host == candidate.host && configured.port == candidate.port
    }

    fun isSameOrigin(configuredRaw: String?, urlRaw: String?): Boolean =
        isSameOrigin(parseServerOrigin(configuredRaw), parseUrl(urlRaw))

    fun format(origin: NormalizedOrigin): String {
        val host = if (origin.host.contains(':')) "[${origin.host}]" else origin.host
        return if (origin.port == 443) "https://$host" else "https://$host:${origin.port}"
    }
}

object WebViewGate {
    const val MIN_MAJOR = 87

    fun majorOf(versionName: String?): Int? {
        val token = versionName?.trim()?.substringBefore('.') ?: return null
        if (token.isEmpty()) return null
        return token.toIntOrNull()?.takeIf { it >= 0 }
    }

    fun isSupported(versionName: String?): Boolean = (majorOf(versionName) ?: -1) >= MIN_MAJOR
}

enum class HttpStatusAction { NONE, CERT, HTTP }

object HttpStatusPolicy {
    fun classify(statusCode: Int): HttpStatusAction = when (statusCode) {
        400, 403 -> HttpStatusAction.HTTP
        495, 496 -> HttpStatusAction.CERT
        in 500..599 -> HttpStatusAction.HTTP
        else -> HttpStatusAction.NONE
    }
}

object KeyTypePolicy {
    fun accepts(keyTypes: Array<String>?, certKeyAlgorithm: String): Boolean {
        val certType = when (certKeyAlgorithm.trim().uppercase(Locale.ROOT)) {
            "RSA" -> "RSA"
            "EC", "ECDSA", "ELLIPTIC_CURVE" -> "EC"
            else -> return false
        }
        if (keyTypes.isNullOrEmpty()) return true
        return keyTypes.any { candidate ->
            candidate.equals(certType, ignoreCase = true) ||
                (certType == "EC" && candidate.equals("ECDSA", ignoreCase = true))
        }
    }
}

/** D-7=A1 与 IN-13 第 6 项：每实例 WebView origin / 证书 / Cookie 隔离纯策略。 */
object WebViewInstancePolicy {
    /** D-7=A1：绝不拦截并重发请求（防绕开 mTLS 回调与截断 SSE），不注入自定义能力请求头。 */
    const val INTERCEPT_AND_REISSUE_REQUESTS: Boolean = false
    const val INJECT_CUSTOM_CAPABILITY_HEADERS: Boolean = false

    /** Cookie/存储仅在完全相同 https origin（同 host 且同 port）之间视为同一安全上下文。 */
    fun sharesCookieContext(originA: String?, originB: String?): Boolean =
        OriginPolicy.isSameOrigin(originA, originB)

    fun allowsCertForInstance(instanceOrigin: String?, host: String?, port: Int): Boolean =
        OriginPolicy.matchesHostPort(OriginPolicy.parseServerOrigin(instanceOrigin), host, port)

    /** 本地活动连接 profile id（证书槽与 WebUI origin 根地址，不含未配置的远端来源 origin）。 */
    fun activeLocalProfileId(config: AppConfig): String =
        config.activeInstanceId.ifBlank { config.instanceId }.ifBlank {
            config.instances.firstOrNull()?.instanceId.orEmpty()
        }.ifBlank { "local" }

    /**
     * P1-5：拆分「WebUI 来源路由 instance（#/i/<id>/...）」与「本地连接 profile / mTLS 证书槽 instance」：
     * - 目标 instance 命中本地已配置 profile（instances 或当前 config.instanceId）→ 用该本地 profile 的 origin 与证书槽；
     * - 目标 instance 为空、为 local 别名或未配置的远端 origin → 回落当前活动本地 profile 的 origin 与证书槽；
     * - routeInstanceId 保留合法来源 instance（供 `#/i/<id>/...` 按 origin_instance 过滤），绝不用于查本地证书槽。
     */
    fun resolveSession(config: AppConfig, requestedInstance: String?): WebSessionPlan {
        val fallbackLocal = activeLocalProfileId(config)
        val req = requestedInstance?.trim().orEmpty()
        val knownLocal = req.isNotEmpty() && (
            config.instances.any { it.instanceId == req } || req == config.instanceId
        )
        val localProfile = if (knownLocal) config.profileFor(req) else config.profileFor(fallbackLocal)
        val localId = localProfile.instanceId.ifBlank { fallbackLocal }
        val routeId = when {
            req.isEmpty() || req == "local" -> localId
            RoutePolicy.isValidInstanceId(req) -> req
            else -> localId
        }
        val origin = localProfile.serverOrigin.ifBlank { config.serverOrigin }
        val root = origin.trimEnd('/') + AppConfig.normalizeWebPath(localProfile.webuiBasePath, true)
        return WebSessionPlan(localId, routeId, root, origin)
    }

    /** P1-4：本地 profile 切换或跨 origin 时须清 Cookie 与客户端证书偏好，防旧实例会话/证书串用。 */
    fun shouldClearWebSession(
        oldLocalInstanceId: String?,
        oldOrigin: String?,
        newLocalInstanceId: String,
        newOrigin: String,
    ): Boolean {
        if (oldLocalInstanceId.isNullOrBlank()) return false
        return oldLocalInstanceId != newLocalInstanceId || !sharesCookieContext(oldOrigin, newOrigin)
    }
}

/** WebView 本地会话计划：`localProfileInstanceId` 绑定证书/origin 槽，`routeInstanceId` 绑定 hash 来源路由。 */
data class WebSessionPlan(
    val localProfileInstanceId: String,
    val routeInstanceId: String,
    val rootUrl: String,
    val origin: String,
)

data class RouteTarget(
    val namespace: String,
    val instance: String? = null,
    val room: String? = null,
    val seat: String? = null,
) {
    val isGroup: Boolean get() = room != null
}

object RoutePolicy {

    val ALLOWED_QUERY_KEYS = setOf("instance", "seat", "focus", "source")
    private const val MAX_QUERY_CHARS = 256
    private const val MAX_QUERY_PAIRS = 4
    private const val MAX_QUERY_VALUE_CHARS = 128
    private val QUERY_VALUE = Regex("^[A-Za-z0-9._~:@/%-]{1,128}$")
    private val BAD_PERCENT = Regex("%(?![0-9A-Fa-f]{2})")
    private val V2_SEAT_KEYS = setOf("instance", "ns", "seat")
    private val V2_GROUP_KEYS = setOf("instance", "ns", "room")
    private const val MAX_V2_RAW_QUERY_CHARS = 1024

    /** 单源委托 [ConfigValidation.namespace]，保持与 T1/JSON 导入逐条一致。 */
    fun isValidNamespace(namespace: String): Boolean =
        ConfigValidation.namespace(namespace).isSuccess

    fun isValidAgentId(agentId: String): Boolean =
        ConfigValidation.agentId(agentId).isSuccess

    fun isValidInstanceId(instanceId: String): Boolean =
        ConfigValidation.instanceId(instanceId).isSuccess

    fun isValidRoom(room: String): Boolean = ConfigValidation.room(room).isSuccess

    /** 兼容返回命名空间字符串；完整路由参数用 [parseRoute]。 */
    fun parseDeepLink(raw: String?): String? = parseRoute(raw)?.namespace

    /** 解析冻结 v2 深链（mqttagent://v2/seat|group?...）与兼容旧 mqttagent://space/<ns>。 */
    fun parseRoute(raw: String?): RouteTarget? {
        val text = raw?.trim().orEmpty()
        if (text.isEmpty()) return null
        val uri = try {
            URI(text)
        } catch (_: Exception) {
            return null
        }
        if (!uri.scheme.equals("mqttagent", ignoreCase = true)) return null
        if (uri.rawUserInfo != null || uri.rawFragment != null) return null
        return when (uri.host?.lowercase(Locale.ROOT)) {
            "v2" -> parseV2Route(uri)
            "space" -> parseLegacySpace(uri)?.let { RouteTarget(namespace = it) }
            else -> null
        }
    }

    private fun parseV2Route(uri: URI): RouteTarget? {
        val rawPath = uri.rawPath ?: return null
        if (uri.port >= 0) return null
        if (rawPath != "/seat" && rawPath != "/group") return null
        val isGroup = rawPath == "/group"
        val query = uri.rawQuery ?: return null
        val expectedKeys = if (isGroup) V2_GROUP_KEYS else V2_SEAT_KEYS
        val values = parseStrictV2Query(query, expectedKeys) ?: return null
        val instance = values["instance"] ?: return null
        val namespace = values["ns"] ?: return null
        if (!isValidInstanceId(instance) || !isValidNamespace(namespace)) return null
        if (isGroup) {
            val room = values["room"] ?: return null
            if (!isValidRoom(room)) return null
            return RouteTarget(namespace = namespace, instance = instance, room = room)
        }
        val seat = values["seat"] ?: return null
        if (!isValidAgentId(seat)) return null
        return RouteTarget(namespace = namespace, instance = instance, seat = seat)
    }

    private fun parseStrictV2Query(rawQuery: String, expectedKeys: Set<String>): Map<String, String>? {
        if (rawQuery.isEmpty() || rawQuery.length > MAX_V2_RAW_QUERY_CHARS) return null
        val pairs = rawQuery.split('&')
        if (pairs.size != expectedKeys.size) return null
        val out = mutableMapOf<String, String>()
        for (pair in pairs) {
            val sep = pair.indexOf('=')
            if (sep <= 0 || pair.indexOf('=', sep + 1) >= 0) return null
            val key = pair.substring(0, sep)
            val rawValue = pair.substring(sep + 1)
            if (key !in expectedKeys || out.containsKey(key)) return null
            if (rawValue.isEmpty() || BAD_PERCENT.containsMatchIn(rawValue)) return null
            val decoded = try {
                URLDecoder.decode(rawValue, StandardCharsets.UTF_8.name())
            } catch (_: Exception) {
                return null
            }
            if (decoded.isEmpty() || decoded.length > 128) return null
            if (decoded.any { it.isWhitespace() || it.isISOControl() || it == '\\' || it == '"' || it == '\'' || it == '<' || it == '>' || it == '&' || it == '#' || it == '=' }) {
                return null
            }
            out[key] = decoded
        }
        return if (out.keys == expectedKeys) out else null
    }

    private fun parseLegacySpace(uri: URI): String? {
        if (uri.port >= 0) return null
        val query = uri.rawQuery
        if (query != null && !isSafeQuery(query)) return null
        val path = uri.rawPath ?: return null
        if (!path.startsWith("/")) return null
        val decoded = try {
            URLDecoder.decode(path.substring(1), StandardCharsets.UTF_8.name())
        } catch (_: Exception) {
            return null
        }
        if (decoded.isEmpty()) return null
        return decoded.takeIf { isValidNamespace(it) }
    }

    fun isSafeQuery(rawQuery: String): Boolean {
        if (rawQuery.isEmpty() || rawQuery.length > MAX_QUERY_CHARS) return false
        val pairs = rawQuery.split('&')
        if (pairs.size > MAX_QUERY_PAIRS) return false
        val seen = mutableSetOf<String>()
        for (pair in pairs) {
            val separator = pair.indexOf('=')
            if (separator <= 0) return false
            val key = pair.substring(0, separator)
            val value = pair.substring(separator + 1)
            if (key !in ALLOWED_QUERY_KEYS || !seen.add(key)) return false
            if (!isSafeQueryValue(value)) return false
        }
        return true
    }

    private fun isSafeQueryValue(raw: String): Boolean {
        if (!QUERY_VALUE.matches(raw)) return false
        val decoded = try {
            URLDecoder.decode(raw, StandardCharsets.UTF_8.name())
        } catch (_: Exception) {
            return false
        }
        if (decoded.length > MAX_QUERY_VALUE_CHARS) return false
        return decoded.all { c ->
            c.code in 0x21..0x7E && c != '&' && c != '=' && c != '#' &&
                c != '\\' && c != '"' && c != '\'' && c != '<' && c != '>'
        }
    }

    fun encodeNamespace(namespace: String): String =
        URLEncoder.encode(namespace, StandardCharsets.UTF_8.name())
            .replace("+", "%20")
            .replace("%2F", "/")

    private fun encodeQueryValue(value: String): String =
        URLEncoder.encode(value, StandardCharsets.UTF_8.name())

    /** 旧单参签名保留；带 instance 重载输出 T2 互通的 #/i/<iid>/space?ns=... / #/i/<iid>/group?ns=...&room=...。 */
    fun hashFor(namespace: String): String = "#/space/${encodeNamespace(namespace)}"

    fun hashFor(instance: String, namespace: String, room: String? = null): String {
        require(isValidInstanceId(instance)) { "非法 instance_id" }
        require(isValidNamespace(namespace)) { "非法 namespace" }
        val nsEnc = encodeQueryValue(namespace)
        if (room == null) return "#/i/$instance/space?ns=$nsEnc"
        require(isValidRoom(room)) { "非法 room" }
        return "#/i/$instance/group?ns=$nsEnc&room=${encodeQueryValue(room)}"
    }

    fun hashForTarget(target: RouteTarget, fallbackInstance: String): String {
        val iid = target.instance ?: fallbackInstance
        return if (isValidInstanceId(iid)) hashFor(iid, target.namespace, target.room) else hashFor(target.namespace)
    }

    fun deepLinkFor(namespace: String): String = "mqttagent://space/${encodeNamespace(namespace)}"

    fun hotRouteScript(namespace: String): String = "location.hash='${escapeJs(hashFor(namespace))}';"

    fun hotRouteScript(instance: String, namespace: String, room: String? = null): String =
        "location.hash='${escapeJs(hashFor(instance, namespace, room))}';"

    private fun escapeJs(raw: String): String = raw
        .replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("<", "\\u003C")
}

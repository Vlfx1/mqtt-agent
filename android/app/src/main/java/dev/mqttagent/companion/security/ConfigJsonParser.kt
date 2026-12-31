package dev.mqttagent.companion.security

import org.json.JSONArray
import org.json.JSONObject
import java.net.IDN
import java.net.Inet6Address
import java.net.InetAddress

internal data class ImportedInstance(
    val instanceId: String,
    val instanceLabel: String? = null,
    val serverOrigin: String? = null,
    val webuiBasePath: String? = null,
    val mqttWsPath: String? = null,
    val mqttUsername: String? = null,
    val listenNamespace: String? = null,
    val listenAgentId: String? = null,
    val watchGroups: Boolean? = null,
    val watchMentionAll: Boolean? = null,
    val authMode: String? = null,
    val allowedOrigins: List<String>? = null,
    val dualSubscribeLegacyV1: Boolean? = null,
    val password: CharArray? = null,
)

internal data class ImportedConfig(
    val serverOrigin: String? = null,
    val webuiBasePath: String? = null,
    val mqttWsPath: String? = null,
    val mqttUsername: String? = null,
    val listenNamespace: String? = null,
    val listenAgentId: String? = null,
    val watchGroups: Boolean? = null,
    val watchMentionAll: Boolean? = null,
    val password: CharArray? = null,
    val instances: List<ImportedInstance>? = null,
    val activeInstanceId: String? = null,
    val allowedOrigins: List<String>? = null,
    val dualSubscribeLegacyV1: Boolean? = null,
    val instanceId: String? = null,
    val authMode: String? = null,
)

/**
 * Strict whitelist parser for JSON import (IN-13 支持 `instances` 多实例数组与旧单实例键).
 * 非密钥字段之外仅允许 `mqtt_password`；`.p12`/私钥/管理 token 等键一律拒绝；整单全有或全无。
 */
internal object ConfigJsonParser {
    const val MAX_BYTES = 16 * 1024
    const val MAX_PASSWORD_CHARS = 512
    const val MAX_USERNAME_CHARS = 128

    private val ALLOWED = setOf(
        "server_origin",
        "webui_base_path",
        "mqtt_ws_path",
        "mqtt_username",
        "mqtt_password",
        "listen_ns",
        "listen_agent",
        "watch_groups",
        "watch_mention_all",
        "instances",
        "active_instance_id",
        "allowed_origins",
        "dual_subscribe_legacy_v1",
        "instance_id",
        "instance_label",
        "auth_mode",
    )
    private val INSTANCE_ALLOWED = setOf(
        "instance_id",
        "instance_label",
        "server_origin",
        "webui_base_path",
        "mqtt_ws_path",
        "mqtt_username",
        "listen_ns",
        "listen_agent",
        "watch_groups",
        "watch_mention_all",
        "auth_mode",
        "allowed_origins",
        "dual_subscribe_legacy_v1",
        "mqtt_password",
    )
    private val FORBIDDEN = setOf(".p12", "p12", "admin_token", "private_key", "keystore")

    fun parse(raw: String): Result<ImportedConfig> = runCatching {
        require(raw.toByteArray(Charsets.UTF_8).size <= MAX_BYTES) { "JSON 超过 16 KiB" }
        val obj = JSONObject(raw)
        val keys = obj.keys().asSequence().toSet()
        val forbidden = keys.intersect(FORBIDDEN)
        require(forbidden.isEmpty()) { "JSON 不得包含 ${forbidden.sorted().joinToString(",")}" }
        val unknown = keys - ALLOWED
        require(unknown.isEmpty()) { "JSON 含不允许的键：${unknown.sorted().joinToString(",")}" }

        val origin = string(obj, "server_origin")?.let {
            ConfigValidation.origin(it).getOrThrow()
        }
        val webui = string(obj, "webui_base_path")?.let {
            ConfigValidation.webPath(it).getOrThrow()
        }
        val wsPath = string(obj, "mqtt_ws_path")?.let {
            ConfigValidation.webPath(it).getOrThrow()
        }
        val username = string(obj, "mqtt_username")?.let {
            ConfigValidation.username(it).getOrThrow()
        }
        val namespace = string(obj, "listen_ns")?.let {
            ConfigValidation.namespace(it).getOrThrow()
        }
        val agentId = string(obj, "listen_agent")?.let {
            ConfigValidation.agentId(it).getOrThrow()
        }
        val watchGroups = bool(obj, "watch_groups")
        val watchMentionAll = bool(obj, "watch_mention_all")
        val password = string(obj, "mqtt_password")?.let { value ->
            require(value.isNotEmpty()) { "mqtt_password 不能为空" }
            require(value.length <= MAX_PASSWORD_CHARS) { "mqtt_password 过长" }
            value.toCharArray()
        }
        val instanceId = string(obj, "instance_id")?.let {
            ConfigValidation.instanceId(it).getOrThrow()
        }
        val activeInstanceId = string(obj, "active_instance_id")?.let {
            ConfigValidation.instanceId(it).getOrThrow()
        }
        val allowedOrigins = stringList(obj, "allowed_origins")?.map {
            ConfigValidation.instanceId(it).getOrThrow()
        }
        val dualSubV1 = bool(obj, "dual_subscribe_legacy_v1")
        val authMode = string(obj, "auth_mode")?.let { ConfigValidation.authMode(it).getOrThrow() }
        val instances = if (obj.has("instances")) parseInstances(obj.getJSONArray("instances")) else null

        ImportedConfig(
            serverOrigin = origin,
            webuiBasePath = webui,
            mqttWsPath = wsPath,
            mqttUsername = username,
            listenNamespace = namespace,
            listenAgentId = agentId,
            watchGroups = watchGroups,
            watchMentionAll = watchMentionAll,
            password = password,
            instances = instances,
            activeInstanceId = activeInstanceId,
            allowedOrigins = allowedOrigins,
            dualSubscribeLegacyV1 = dualSubV1,
            instanceId = instanceId,
            authMode = authMode,
        )
    }

    private fun parseInstances(array: JSONArray?): List<ImportedInstance>? {
        if (array == null) return null
        require(array.length() in 1..32) { "instances 数量须在 1..32" }
        val out = ArrayList<ImportedInstance>(array.length())
        val seenIds = mutableSetOf<String>()
        try {
            for (i in 0 until array.length()) {
                val item = array.get(i)
                require(item is JSONObject) { "instances[$i] 必须是对象" }
                val itemKeys = item.keys().asSequence().toSet()
                require(itemKeys.intersect(FORBIDDEN).isEmpty()) { "instances[$i] 含禁用键" }
                require(itemKeys.all { it in INSTANCE_ALLOWED }) { "instances[$i] 含不允许的键" }
                require(item.has("instance_id")) { "instances[$i] 缺 instance_id" }
                val id = ConfigValidation.instanceId(item.getString("instance_id")).getOrThrow()
                require(seenIds.add(id)) { "instance_id 重复：$id" }
                val pwd = string(item, "mqtt_password")?.let { value ->
                    require(value.isNotEmpty() && value.length <= MAX_PASSWORD_CHARS) { "实例密码非法" }
                    value.toCharArray()
                }
                out.add(
                    ImportedInstance(
                        instanceId = id,
                        instanceLabel = string(item, "instance_label"),
                        serverOrigin = string(item, "server_origin")?.let {
                            ConfigValidation.origin(it).getOrThrow()
                        },
                        webuiBasePath = string(item, "webui_base_path")?.let {
                            ConfigValidation.webPath(it).getOrThrow()
                        },
                        mqttWsPath = string(item, "mqtt_ws_path")?.let {
                            ConfigValidation.webPath(it).getOrThrow()
                        },
                        mqttUsername = string(item, "mqtt_username")?.let {
                            ConfigValidation.username(it).getOrThrow()
                        },
                        listenNamespace = string(item, "listen_ns")?.let {
                            ConfigValidation.namespace(it).getOrThrow()
                        },
                        listenAgentId = string(item, "listen_agent")?.let {
                            ConfigValidation.agentId(it).getOrThrow()
                        },
                        watchGroups = bool(item, "watch_groups"),
                        watchMentionAll = bool(item, "watch_mention_all"),
                        authMode = string(item, "auth_mode")?.let {
                            ConfigValidation.authMode(it).getOrThrow()
                        },
                        allowedOrigins = stringList(item, "allowed_origins")?.map {
                            ConfigValidation.instanceId(it).getOrThrow()
                        },
                        dualSubscribeLegacyV1 = bool(item, "dual_subscribe_legacy_v1"),
                        password = pwd,
                    ),
                )
            }
        } catch (t: Throwable) {
            out.forEach { it.password?.fill('\u0000') }
            throw t
        }
        return out
    }

    private fun string(obj: JSONObject, key: String): String? {
        if (!obj.has(key)) return null
        val value = obj.get(key)
        require(value is String) { "$key 必须是字符串" }
        return value
    }

    private fun bool(obj: JSONObject, key: String): Boolean? {
        if (!obj.has(key)) return null
        val value = obj.get(key)
        require(value is Boolean) { "$key 必须是布尔值" }
        return value
    }

    private fun stringList(obj: JSONObject, key: String): List<String>? {
        if (!obj.has(key)) return null
        val arr = obj.get(key)
        require(arr is JSONArray) { "$key 必须是字符串数组" }
        val out = ArrayList<String>(arr.length())
        for (i in 0 until arr.length()) {
            val v = arr.get(i)
            require(v is String && v.isNotBlank()) { "$key 元素必须是非空字符串" }
            out.add(v)
        }
        return out
    }
}

/** 单一校验源：ConfigJsonParser、ConfigStore、Pkcs12 与 RoutePolicy 均委托本对象，禁止复制规则。 */
internal object ConfigValidation {
    private val AGENT_ID = Regex("^[a-z0-9][a-z0-9._-]{0,63}$")
    private val INSTANCE_ID = Regex("^[a-z0-9][a-z0-9-]{1,62}$")
    private val ROOM = Regex("^[a-z0-9][a-z0-9._-]{0,31}$")
    private val HOST_LABEL = Regex("^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")

    fun instanceId(raw: String): Result<String> = runCatching {
        require(INSTANCE_ID.matches(raw)) { "instance_id 必须匹配 ^[a-z0-9][a-z0-9-]{1,62}$" }
        raw
    }

    fun room(raw: String): Result<String> = runCatching {
        require(ROOM.matches(raw) && raw != "." && raw != "..") { "room 必须匹配 ^[a-z0-9][a-z0-9._-]{0,31}$" }
        raw
    }

    fun authMode(raw: String): Result<String> = runCatching {
        val mode = raw.trim().lowercase()
        require(mode in setOf("password", "oauth", "mtls")) { "auth_mode 仅支持 password/oauth/mtls" }
        mode
    }

    fun origin(raw: String): Result<String> = runCatching {
        val text = raw.trim()
        require(text.isNotEmpty()) { "serverOrigin 不能为空" }
        require(text.none { it.isWhitespace() || it.isISOControl() }) { "serverOrigin 不能含空白" }
        require(text.startsWith("https://", ignoreCase = true)) { "serverOrigin 必须是 https://" }
        val rest = text.substring(8)
        require(rest.isNotEmpty()) { "serverOrigin 缺少主机名" }
        require(!rest.any { it == '?' || it == '#' || it == '@' }) { "serverOrigin 不能含 query/fragment/userinfo" }

        if (rest.startsWith("[")) {
            return@runCatching parseIpv6Origin(rest)
        }
        require(!rest.contains('[') && !rest.contains(']')) { "serverOrigin 方括号仅用于合法 IPv6 字面量" }
        val authority = rest.removeSuffix("/")
        require(authority.isNotEmpty() && !authority.contains('/')) { "serverOrigin 不能含路径" }
        val colon = authority.lastIndexOf(':')
        val hostRaw = if (colon >= 0) authority.substring(0, colon) else authority
        val portRaw = if (colon >= 0) authority.substring(colon + 1) else null
        require(hostRaw.isNotEmpty()) { "serverOrigin 缺少主机名" }
        val host = IDN.toASCII(hostRaw, IDN.ALLOW_UNASSIGNED).lowercase()
        require(host.length <= 253) { "serverOrigin 主机名过长" }
        require(host.split('.').all { HOST_LABEL.matches(it) }) { "serverOrigin 主机名非法" }
        val port = parsePort(portRaw)
        val suffix = if (port != null && port != 443) ":$port" else ""
        "https://$host$suffix"
    }

    private fun parseIpv6Origin(rest: String): String {
        val close = rest.indexOf(']')
        require(close > 1) { "IPv6 字面量缺少右方括号" }
        val literal = rest.substring(1, close)
        val tailRaw = rest.substring(close + 1)
        val tail = tailRaw.removeSuffix("/")
        require(tailRaw == tail || tailRaw == "$tail/") { "IPv6 origin 不能含路径" }
        require(tail.isEmpty() || tail.startsWith(":")) { "IPv6 origin 端口格式非法" }
        require(literal.contains(':') && literal.all { it in "0123456789abcdefABCDEF:." }) {
            "IPv6 字面量含非法字符"
        }
        val parsed = InetAddress.getByName(literal)
        require(parsed is Inet6Address) { "必须是合法 IPv6 字面量" }
        val port = parsePort(if (tail.isEmpty()) null else tail.substring(1))
        val suffix = if (port != null && port != 443) ":$port" else ""
        return "https://[${literal.lowercase()}]$suffix"
    }

    private fun parsePort(portRaw: String?): Int? = portRaw?.let {
        require(it.isNotEmpty() && it.all(Char::isDigit)) { "serverOrigin 端口非法" }
        it.toIntOrNull()?.takeIf { value -> value in 1..65535 }
            ?: throw IllegalArgumentException("serverOrigin 端口非法")
    }

    fun webPath(raw: String): Result<String> = runCatching {
        val text = raw.trim()
        require(text.isNotEmpty()) { "路径不能为空" }
        require(text.none { it.isWhitespace() || it.isISOControl() }) { "路径不能含空白" }
        require(!text.contains('?') && !text.contains('#')) { "路径不能含 query/fragment" }
        val path = if (text.startsWith("/")) text else "/$text"
        require(!path.contains("//")) { "路径不能含连续 //" }
        require(path.split('/').none { it == "." || it == ".." }) { "路径不能含 . 或 .. 段" }
        path
    }

    fun namespace(raw: String): Result<String> = runCatching {
        require(raw.isNotEmpty()) { "namespace 不能为空" }
        require(raw.length <= 128) { "namespace 过长" }
        require(!raw.contains('+') && !raw.contains('#')) { "namespace 不能含 + 或 #" }
        require(raw.none { it.isWhitespace() || it.isISOControl() }) { "namespace 不能含空白" }
        require(!raw.startsWith('$')) { "namespace 不能以 $ 开头" }
        require(!raw.startsWith('/') && !raw.endsWith('/') && !raw.contains("//")) {
            "namespace 不能以 / 开头/结尾或含 //"
        }
        require(raw.split('/').none { it == "." || it == ".." }) {
            "namespace 不能含 . 或 .. 段"
        }
        raw
    }

    fun agentId(raw: String): Result<String> = runCatching {
        require(AGENT_ID.matches(raw)) {
            "agentId 必须匹配 ^[a-z0-9][a-z0-9._-]{0,63}$"
        }
        raw
    }

    fun username(raw: String): Result<String> = runCatching {
        require(raw.isNotEmpty()) { "mqttUsername 不能为空" }
        require(raw.length <= ConfigJsonParser.MAX_USERNAME_CHARS) { "mqttUsername 过长" }
        require(raw.none { it.isWhitespace() || it.isISOControl() }) {
            "mqttUsername 含空白或控制字符"
        }
        raw
    }
}

package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.security.ConfigValidation

/**
 * IN-13 v2 六段业务主题编解码（纯 JVM）：
 * `v2/<instance_id>/<ns_encoded>/<资源类>/<标识>/<动作>`，固定索引 0..5。
 * `<ns_encoded>` 仅允许 `/` ↔ 大写 `%2F`，拒绝 `+`/`#`/小写 hex/非必要转义并强制往返一致，
 * 与 Python `v2_addressing.encode_ns_topic`/`decode_ns_topic` 规则对齐（禁通用 URLDecoder）。
 */
object V2Topics {
    val INSTANCE_ID_RE = Regex("^[a-z0-9][a-z0-9-]{1,62}$")
    val NS_SEG_RE = Regex("^[a-z0-9][a-z0-9._-]{0,62}$")
    val ROOM_RE = Regex("^[a-z0-9][a-z0-9._-]{0,31}$")
    private val NON_CANONICAL_PERCENT = Regex("%(?!2F)")
    private const val MAX_NS_BYTES = 128
    private const val MAX_NS_SEGMENTS = 8
    const val WILDCARD_ORIGIN = "+"

    data class BusinessTopic(
        val originInstance: String,
        val namespace: String,
        val isGroup: Boolean,
        val seat: String? = null,
        val room: String? = null,
    )

    fun isValidInstanceId(instanceId: String): Boolean =
        ConfigValidation.instanceId(instanceId).isSuccess

    fun isValidNamespace(ns: String): Boolean {
        if (ns.isEmpty() || ns.toByteArray(Charsets.UTF_8).size > MAX_NS_BYTES) return false
        if (ns.any { it.isWhitespace() || it.isISOControl() }) return false
        if (ns.startsWith('/') || ns.endsWith('/') || ns.contains("//")) return false
        val segs = ns.split('/')
        if (segs.size > MAX_NS_SEGMENTS) return false
        if (segs.any { it == "." || it == ".." || !NS_SEG_RE.matches(it) }) return false
        return !segs.first().all(Char::isDigit)
    }

    fun encodeNs(ns: String): String {
        require(isValidNamespace(ns)) { "非法 v2 namespace" }
        return ns.replace("/", "%2F")
    }

    /** 严格规范解码；非规范 `%`（含小写 %2f、非必要 %72）、`+`、非法字符一律返回 null。 */
    fun decodeNs(encoded: String): String? {
        if (encoded.isEmpty() || encoded.startsWith('$')) return null
        if (encoded.any { it == '/' || it == '+' || it == '#' || it == '\\' || it.isWhitespace() || it.isISOControl() }) {
            return null
        }
        if (NON_CANONICAL_PERCENT.containsMatchIn(encoded)) return null
        val decoded = encoded.replace("%2F", "/")
        if (!isValidNamespace(decoded)) return null
        return if (runCatching { encodeNs(decoded) }.getOrNull() == encoded) decoded else null
    }

    /** 解析六段业务主题；非精确六段业务模板返回 null（名片/状态/results 等不属消息流）。 */
    fun parseBusinessTopic(topic: String): BusinessTopic? {
        // 入站业务主题严禁任何通配符（订阅 filter 与入站解析严格分离）。
        if (topic.contains('+') || topic.contains('#')) return null
        val segs = topic.split('/')
        if (segs.size != 6 || segs[0] != "v2") return null
        val origin = segs[1]
        if (!isValidInstanceId(origin)) return null
        val ns = decodeNs(segs[2]) ?: return null
        return when {
            segs[3] == "tasks" && segs[5] == "inbox" &&
                ConfigValidation.agentId(segs[4]).isSuccess ->
                BusinessTopic(origin, ns, isGroup = false, seat = segs[4])
            segs[3] == "groups" && segs[5] == "messages" && ROOM_RE.matches(segs[4]) ->
                BusinessTopic(origin, ns, isGroup = true, room = segs[4])
            else -> null
        }
    }

    fun inboxTopic(origin: String, ns: String, seat: String): String {
        require(isValidInstanceId(origin)) { "非法 origin instance_id" }
        require(ConfigValidation.agentId(seat).isSuccess) { "非法 seat" }
        return "v2/$origin/${encodeNs(ns)}/tasks/$seat/inbox"
    }

    fun groupTopicFilter(origin: String, ns: String): String {
        require(isValidInstanceId(origin)) { "非法 origin instance_id" }
        return "v2/$origin/${encodeNs(ns)}/groups/+/messages"
    }

    /**
     * 单层通配 origin 的 inbox 订阅 filter：仅 origin 段为 `+`，ns 与 seat 仍严格精确。
     * 仅用于 allowedOrigins 空白名单的默认订阅，不可传入 [parseBusinessTopic]。
     */
    fun wildcardOriginInboxFilter(ns: String, seat: String): String {
        require(ConfigValidation.agentId(seat).isSuccess) { "非法 seat" }
        return "v2/$WILDCARD_ORIGIN/${encodeNs(ns)}/tasks/$seat/inbox"
    }

    /** 单层通配 origin 的群消息订阅 filter：仅 origin 段（与既有 room 段）为 `+`。 */
    fun wildcardOriginGroupFilter(ns: String): String =
        "v2/$WILDCARD_ORIGIN/${encodeNs(ns)}/groups/+/messages"

    /** allowedOrigins 空白名单（全为空/缺失）时启用 `v2/+` 单层通配订阅。 */
    fun wildcardOriginEnabled(allowedOrigins: List<String>): Boolean =
        allowedOrigins.all { it.isBlank() }

    /** 允许订阅的 origin 白名单：本机实例在前，后接配置 allowedOrigins，去重且仅收合法 instance_id。 */
    fun allowedOriginWhitelist(localInstanceId: String, allowedOrigins: List<String>): List<String> {
        val out = LinkedHashSet<String>()
        if (isValidInstanceId(localInstanceId)) out.add(localInstanceId)
        for (raw in allowedOrigins) {
            val candidate = raw.trim()
            if (isValidInstanceId(candidate)) out.add(candidate)
        }
        if (out.isEmpty()) out.add("local")
        return out.toList()
    }
}

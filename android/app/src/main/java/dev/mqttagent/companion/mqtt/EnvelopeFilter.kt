package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.IncomingAlert
import dev.mqttagent.companion.security.Redactor
import org.json.JSONArray
import org.json.JSONObject
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction

data class FilterConfig(
    val listenNamespace: String,
    val listenAgentId: String,
    val watchGroups: Boolean,
    val watchMentionAll: Boolean,
    val localInstanceId: String = "local",
    val allowedOrigins: List<String> = emptyList(),
    val allowAnyOrigin: Boolean = false,
)

/**
 * PRE-10 三态（外加 Accepted）：
 * - [Ignore] 合法已知非目标 → 调用方 ack=true；
 * - [DropPoison] 永久畸形或来源实例与主题段1不一致 → 调用方 ack=true + 有界计数告警；
 * - [DeferUnknown] 合法 JSON 但显式未知高版本/schema → 调用方不得立即 ack。
 */
enum class EnvelopeState { Accepted, Ignore, DropPoison, DeferUnknown }

data class EnvelopeClassification(
    val state: EnvelopeState,
    val alert: IncomingAlert? = null,
    val reason: String = "",
    val originInstance: String = "",
)

/**
 * Ordered, deny-by-default envelope filter:
 * payload poison -> strict UTF-8/JSON -> unknown high version (v0/v1/v2 已知) -> topic shape
 * -> wake=false -> explicit kind=ack / ack_for -> origin 校验 -> self-echo -> group mention -> msg id。
 * 普通正文 `ack:` 前缀按普通消息处理，绝不吞信。
 */
object EnvelopeFilter {
    private const val MAX_PAYLOAD = 64 * 1024
    private const val PREVIEW_CHARS = 160
    private val MSG_ID = Regex("^[A-Za-z0-9._:@/-]{1,128}$")

    private data class TopicTarget(
        val namespace: String,
        val room: String?,
        val isGroup: Boolean,
        val isV2: Boolean,
        val topicOrigin: String,
    )

    /** 兼容壳：仅 Accepted 返回告警；Ignore/DropPoison/DeferUnknown 一律 null。 */
    fun filter(topic: String, payload: ByteArray, config: FilterConfig): IncomingAlert? =
        classify(topic, payload, config).alert

    fun classify(
        topic: String,
        payload: ByteArray,
        config: FilterConfig,
    ): EnvelopeClassification {
        if (payload.isEmpty()) return drop("empty-payload")
        if (payload.size > MAX_PAYLOAD) return drop("payload-too-large")
        val text = decodeUtf8(payload) ?: return drop("invalid-utf8")
        val envelope = try {
            JSONObject(text)
        } catch (_: Exception) {
            return drop("non-json")
        }
        unsupportedVersion(envelope)?.let { return defer(it) }
        val localId = config.localInstanceId.ifBlank { "local" }
        val target = matchTopic(topic, config) ?: return ignore("topic-mismatch")
        if (!envelope.optBoolean("wake", true)) return ignore("wake-false")
        if (isAckEnvelope(envelope)) return ignore("ack")

        val rawOrigin = envelope.opt("origin_instance")
        if (rawOrigin != null && rawOrigin != JSONObject.NULL && rawOrigin !is String) {
            return drop("invalid-origin-instance")
        }
        val originText = (rawOrigin as? String).orEmpty()
        val originInstance: String
        if (target.isV2) {
            // 主题段 1 为 broker/ACL 约束的来源实例；payload origin_instance 非空时必须一致。
            if (originText.isNotEmpty() && originText != target.topicOrigin) {
                return drop("origin-instance-mismatch")
            }
            originInstance = target.topicOrigin
        } else {
            originInstance = localId
        }

        val from = envelope.optString("from", "")
        val fromNs = envelope.optString("from_ns", "")
        if (from == config.listenAgentId) {
            if (target.isV2) {
                // 契约 :768：严禁空 from_ns 判自发；必须 origin_instance 本机且 from_ns == target.namespace。
                if (originInstance == localId && fromNs.isNotBlank() && fromNs == target.namespace) {
                    return ignore("self-echo")
                }
            } else if (fromNs.isBlank() || fromNs == config.listenNamespace) {
                return ignore("self-echo")
            }
        }

        if (target.isGroup) {
            if (!config.watchGroups) return ignore("group-disabled")
            val mentionTarget = if (target.isV2) {
                "$localId:${target.namespace}/${config.listenAgentId}"
            } else {
                config.listenAgentId
            }
            val mentioned = mentions(envelope, mentionTarget)
            // 契约 §7.4 / IN-07：远端 origin（origin_instance != local_instance）mention_all 强制按 false 处理。
            val mentionAllAllowed = if (target.isV2) originInstance == localId else true
            val mentionAll = mentionAllAllowed && config.watchMentionAll &&
                envelope.optBoolean("mention_all", false)
            if (!mentioned && !mentionAll) return ignore("not-mentioned")
        }

        val msgId = envelope.optString("id", "")
        if (!MSG_ID.matches(msgId)) return drop("invalid-msg-id")
        return EnvelopeClassification(
            state = EnvelopeState.Accepted,
            alert = IncomingAlert(
                msgId = msgId,
                namespace = target.namespace,
                sender = from,
                senderNs = fromNs,
                room = target.room,
                isGroup = target.isGroup,
                bodyPreview = Redactor.redact(envelope.optString("body", "")).take(PREVIEW_CHARS),
                timestampIso = envelope.optString("ts", ""),
                originInstance = originInstance,
                targetSeat = config.listenAgentId,
            ),
            originInstance = originInstance,
        )
    }

    private fun isAckEnvelope(envelope: JSONObject): Boolean {
        if (envelope.optString("kind", "") == "ack") return true
        if (!envelope.has("ack_for")) return false
        return when (val ackFor = envelope.opt("ack_for")) {
            null, JSONObject.NULL -> false
            is String -> ackFor.isNotBlank()
            is JSONArray -> ackFor.length() > 0
            else -> true
        }
    }

    private fun decodeUtf8(payload: ByteArray): String? = try {
        Charsets.UTF_8.newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT)
            .decode(ByteBuffer.wrap(payload))
            .toString()
    } catch (_: CharacterCodingException) {
        null
    }

    /**
     * 显式未知协议版本：`schema` 字段一律不识别；整数 `v` 接受 0/1/2（IN-13 v:2 信封合法）。
     * v>=3、非整数或非数值 v 必须 DeferUnknown（不得盲 ACK 丢未来协议信）。
     */
    private fun unsupportedVersion(envelope: JSONObject): String? {
        if (envelope.has("schema")) return "schema"
        if (!envelope.has("v")) return null
        val version = envelope.opt("v")
        if (version == null || version == JSONObject.NULL) return null
        if (version !is Number) return "v=$version"
        val value = version.toDouble()
        if (value.isNaN() || value < 0.0 || value > 2.0 || value != Math.floor(value)) {
            return "v=$version"
        }
        return null
    }

    private fun matchTopic(topic: String, config: FilterConfig): TopicTarget? {
        if (topic.startsWith("v2/")) {
            val v2 = V2Topics.parseBusinessTopic(topic) ?: return null
            if (!v2.isGroup && v2.seat != config.listenAgentId) return null
            if (!originAllowed(v2.originInstance, config)) return null
            return TopicTarget(v2.namespace, v2.room, v2.isGroup, isV2 = true, topicOrigin = v2.originInstance)
        }
        val inbox = "${config.listenNamespace}/tasks/${config.listenAgentId}/inbox"
        if (topic == inbox) {
            return TopicTarget(config.listenNamespace, null, isGroup = false, isV2 = false, topicOrigin = "")
        }
        val prefix = "${config.listenNamespace}/groups/"
        val suffix = "/messages"
        if (topic.startsWith(prefix) && topic.endsWith(suffix)) {
            val room = topic.substring(prefix.length, topic.length - suffix.length)
            if (room.isNotEmpty() && !room.contains('/')) {
                return TopicTarget(config.listenNamespace, room, isGroup = true, isV2 = false, topicOrigin = "")
            }
        }
        return null
    }

    /**
     * 显式通配开关 [FilterConfig.allowAnyOrigin] 为 true 时放行任意合法 origin（topic 段 1 即来源实例）；
     * 否则（默认 fail-closed）仅放行本机实例 + allowedOrigins 白名单内的合法 origin，
     * 绝不因 allowedOrigins 为空而隐式放行任意 origin。
     */
    private fun originAllowed(origin: String, config: FilterConfig): Boolean {
        if (!V2Topics.isValidInstanceId(origin)) return false
        if (config.allowAnyOrigin) return true
        val localId = config.localInstanceId.ifBlank { "local" }
        return origin in V2Topics.allowedOriginWhitelist(localId, config.allowedOrigins)
    }

    private fun mentions(envelope: JSONObject, target: String): Boolean {
        val array = envelope.optJSONArray("mentions") ?: return false
        for (index in 0 until array.length()) {
            if (array.optString(index) == target) return true
        }
        return false
    }

    private fun ignore(reason: String): EnvelopeClassification =
        EnvelopeClassification(EnvelopeState.Ignore, reason = reason)

    private fun drop(reason: String): EnvelopeClassification =
        EnvelopeClassification(EnvelopeState.DropPoison, reason = reason)

    private fun defer(reason: String): EnvelopeClassification =
        EnvelopeClassification(EnvelopeState.DeferUnknown, reason = reason)
}

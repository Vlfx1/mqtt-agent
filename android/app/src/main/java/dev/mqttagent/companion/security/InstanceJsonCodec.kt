package dev.mqttagent.companion.security

import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.InstanceConfig
import org.json.JSONArray
import org.json.JSONObject

/** 非密钥 `InstanceConfig` 列表 JSON 编解码（密码/证书永不进入此 JSON；v2 损坏解析抛错供 fail-closed）。 */
internal object InstanceJsonCodec {

    fun encodeProfiles(profiles: List<InstanceConfig>): String {
        val arr = JSONArray()
        for (p in profiles) {
            arr.put(
                JSONObject()
                    .put("instance_id", p.instanceId)
                    .put("instance_label", p.instanceLabel)
                    .put("server_origin", p.serverOrigin)
                    .put("webui_base_path", p.webuiBasePath)
                    .put("mqtt_ws_path", p.mqttWsPath)
                    .put("mqtt_username", p.mqttUsername)
                    .put("listen_ns", p.listenNamespace)
                    .put("listen_agent", p.listenAgentId)
                    .put("watch_groups", p.watchGroups)
                    .put("watch_mention_all", p.watchMentionAll)
                    .put("auth_mode", p.authMode)
                    .put("cert_alias", p.certAlias)
                    .put("allowed_origins", JSONArray(p.allowedOrigins))
                    .put("dual_subscribe_legacy_v1", p.dualSubscribeLegacyV1),
            )
        }
        return arr.toString()
    }

    /** 严格解码并逐字段校验；任何损坏/未知 schema/非法字段直接抛 IllegalArgumentException。 */
    fun decodeProfiles(json: String): List<InstanceConfig> {
        val arr = JSONArray(json)
        require(arr.length() in 0..32) { "instances 数量非法" }
        val out = ArrayList<InstanceConfig>(arr.length())
        val seen = mutableSetOf<String>()
        for (i in 0 until arr.length()) {
            val obj = arr.get(i) as? JSONObject ?: throw IllegalArgumentException("instances[$i] 非对象")
            val id = ConfigValidation.instanceId(obj.getString("instance_id")).getOrThrow()
            require(seen.add(id)) { "instance_id 重复：$id" }
            val originRaw = obj.optString("server_origin", "")
            val origin = if (originRaw.isNotBlank()) ConfigValidation.origin(originRaw).getOrThrow() else ""
            val ns = obj.optString("listen_ns", AppConfig.DEFAULT_LISTEN_NAMESPACE)
                .ifBlank { AppConfig.DEFAULT_LISTEN_NAMESPACE }
            ConfigValidation.namespace(ns).getOrThrow()
            val seat = obj.optString("listen_agent", AppConfig.DEFAULT_LISTEN_AGENT_ID)
                .ifBlank { AppConfig.DEFAULT_LISTEN_AGENT_ID }
            ConfigValidation.agentId(seat).getOrThrow()
            val authMode = ConfigValidation.authMode(obj.optString("auth_mode", "password")).getOrThrow()
            val allowed = mutableListOf<String>()
            val ao = obj.optJSONArray("allowed_origins")
            if (ao != null) {
                for (j in 0 until ao.length()) {
                    allowed.add(ConfigValidation.instanceId(ao.getString(j)).getOrThrow())
                }
            }
            out.add(
                InstanceConfig(
                    instanceId = id,
                    instanceLabel = obj.optString("instance_label", ""),
                    serverOrigin = origin,
                    webuiBasePath = obj.optString("webui_base_path", "/mqtt-agent/"),
                    mqttWsPath = obj.optString("mqtt_ws_path", "/mqtt"),
                    mqttUsername = obj.optString("mqtt_username", ""),
                    listenNamespace = ns,
                    listenAgentId = seat,
                    watchGroups = obj.optBoolean("watch_groups", true),
                    watchMentionAll = obj.optBoolean("watch_mention_all", true),
                    authMode = authMode,
                    certAlias = obj.optString("cert_alias", ""),
                    allowedOrigins = allowed,
                    dualSubscribeLegacyV1 = obj.optBoolean("dual_subscribe_legacy_v1", true),
                ),
            )
        }
        return out
    }
}

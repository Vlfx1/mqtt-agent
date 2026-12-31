package dev.mqttagent.companion.mqtt

import android.content.Context
import dev.mqttagent.companion.core.AlertSink
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.ConfigRepository
import dev.mqttagent.companion.core.ConnectionStatus
import dev.mqttagent.companion.core.IncomingAlert
import dev.mqttagent.companion.core.InstanceConfig
import dev.mqttagent.companion.core.MqttObserverEngine

/** 子连接会话钩子：由引擎统一注入共享 DedupeStore 并接管全局状态总线上报（P1-1 / P2-4）。 */
internal interface ChildMqttSessionHooks {
    fun setSharedDedupeStore(store: DedupeStore)
    fun setDirectStatusBusEnabled(enabled: Boolean)
}

/**
 * IN-13 第 5 项：多实例后台会话协调器（解除单 serverOrigin / 单 OriginPolicy / 单 listenNamespace）。
 * - 按 `instance_id` 维护独立子连接（各自 `configRepo.forInstance`、独立 TLS/mTLS 证书与来源白名单）；
 * - 全部子连接共享引擎单一 `DedupeStore`（防并发覆盖同一 SharedPreferences 丢键），状态仅经 sink 上报；
 * - 切换 `activeInstanceId` 仅更新活跃视图与状态归属，绝不销毁其它实例后台订阅；
 * - 档案未变的既有实例不重启；仅新增/变更实例启动或重启，移除实例停止对应子会话。
 */
class MultiInstanceMqttEngine internal constructor(
    private val configRepo: ConfigRepository,
    private val childFactory: (InstanceConfig) -> MqttObserverEngine,
) : MqttObserverEngine {
    constructor(context: Context, configRepo: ConfigRepository) : this(
        configRepo,
        { profile ->
            ReadOnlyMqttClient(context.applicationContext, configRepo.forInstance(profile.instanceId))
        },
    ) {
        sharedDedupeStore = DedupeStore(context.applicationContext)
    }

    /** 全部子连接共享的单一 DedupeStore（Context 次构造器自动创建；单测可经 bindSharedDedupeStore 注入）。 */
    internal var sharedDedupeStore: DedupeStore? = null
        private set

    internal fun bindSharedDedupeStore(store: DedupeStore) {
        sharedDedupeStore = store
    }

    private val reportGlobalStatus: (ConnectionStatus) -> Unit = { status ->
        AppStateBus.updateConnection(status)
    }

    private val lock = Any()
    private val children = LinkedHashMap<String, MqttObserverEngine>()
    private val runningProfiles = HashMap<String, InstanceConfig>()
    private val lastStatusByInstance = HashMap<String, ConnectionStatus>()

    @Volatile
    private var activeInstance: String = ""

    @Volatile
    private var lastSink: AlertSink? = null

    @Volatile
    private var running: Boolean = false

    fun activeInstanceId(): String = activeInstance

    fun childCount(): Int = synchronized(lock) { children.size }

    override fun start(config: AppConfig, sink: AlertSink) {
        val profiles = desiredProfiles(config)
        val active = resolveActiveInstanceId(config, profiles)
        activeInstance = active
        lastSink = sink
        val toStop = mutableListOf<MqttObserverEngine>()
        val toStart = mutableListOf<Pair<MqttObserverEngine, InstanceConfig>>()
        val allActive: List<MqttObserverEngine>
        synchronized(lock) {
            val desiredIds = profiles.map { it.instanceId }.toSet()
            val iter = children.entries.iterator()
            while (iter.hasNext()) {
                val entry = iter.next()
                if (entry.key !in desiredIds || runningProfiles[entry.key] != profiles.first { it.instanceId == entry.key }) {
                    toStop.add(entry.value)
                    lastStatusByInstance.remove(entry.key)
                    iter.remove()
                    runningProfiles.remove(entry.key)
                }
            }
            for (profile in profiles) {
                if (!profile.isConfigured || profile.instanceId.isBlank()) continue
                val existing = children[profile.instanceId]
                if (existing != null && runningProfiles[profile.instanceId] == profile) continue
                val child = childFactory(profile)
                children[profile.instanceId] = child
                runningProfiles[profile.instanceId] = profile
                toStart.add(child to profile)
            }
            allActive = children.values.toList()
            running = true
        }
        for (child in allActive) {
            if (child is ChildMqttSessionHooks) {
                sharedDedupeStore?.let { child.setSharedDedupeStore(it) }
                child.setDirectStatusBusEnabled(false)
            }
        }
        for (old in toStop) runCatching { old.stop() }
        for ((child, profile) in toStart) {
            child.start(asChildAppConfig(profile, config), instanceSink(profile.instanceId, sink))
        }
    }

    /** 轻量热切换活跃实例：仅切换状态归属与上报来源，绝不停止/重启任何子连接。 */
    override fun setActiveInstance(instanceId: String): Boolean {
        val id = instanceId.trim()
        if (id.isEmpty()) return false
        val cached: ConnectionStatus?
        synchronized(lock) {
            activeInstance = id
            cached = lastStatusByInstance[id]
        }
        cached?.let { status ->
            reportGlobalStatus(status)
            runCatching { lastSink?.onConnectionStatus(status) }
        }
        return true
    }

    override fun stop() {
        val snapshot: List<MqttObserverEngine>
        synchronized(lock) {
            running = false
            snapshot = children.values.toList()
            children.clear()
            runningProfiles.clear()
            lastStatusByInstance.clear()
            lastSink = null
        }
        for (child in snapshot) runCatching { child.stop() }
    }

    override fun onNetworkAvailable() {
        val snapshot = synchronized(lock) { children.values.toList() }
        for (child in snapshot) child.onNetworkAvailable()
    }

    override fun onNetworkLost() {
        val snapshot = synchronized(lock) { children.values.toList() }
        for (child in snapshot) child.onNetworkLost()
    }

    override fun isRunning(): Boolean =
        running && synchronized(lock) { children.values.any { it.isRunning() } }

    private fun instanceSink(instanceId: String, outer: AlertSink): AlertSink = object : AlertSink {
        override fun onAlert(alert: IncomingAlert): Boolean {
            val tagged = if (alert.originInstance.isBlank()) alert.copy(originInstance = instanceId) else alert
            return outer.onAlert(tagged)
        }

        override fun onConnectionStatus(status: ConnectionStatus) {
            // 状态仅经 sink 上报，由引擎按 activeInstance 统一写 AppStateBus（防非活跃子连接覆盖全局状态）。
            val isActive = synchronized(lock) {
                lastStatusByInstance[instanceId] = status
                instanceId == activeInstance
            }
            if (isActive) {
                reportGlobalStatus(status)
                outer.onConnectionStatus(status)
            }
        }
    }

    companion object {
        fun desiredProfiles(config: AppConfig): List<InstanceConfig> {
            val raw = if (config.instances.isNotEmpty()) config.instances else listOf(config.toInstanceConfig())
            return raw.filter { it.instanceId.isNotBlank() }.distinctBy { it.instanceId }
        }

        fun resolveActiveInstanceId(config: AppConfig, profiles: List<InstanceConfig>): String {
            val candidates = listOf(config.activeInstanceId, config.instanceId, profiles.firstOrNull()?.instanceId.orEmpty(), "local")
            return candidates.firstOrNull { id -> id.isNotBlank() && (profiles.isEmpty() || profiles.any { it.instanceId == id }) }
                ?: "local"
        }

        // clientId 置空使子会话走 forInstance 作用域的独立 clientId，防多实例互踢。
        fun asChildAppConfig(profile: InstanceConfig, template: AppConfig): AppConfig =
            profile.toAppConfig(template)
    }
}

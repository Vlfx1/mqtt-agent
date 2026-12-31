package dev.mqttagent.companion.mqtt

import android.content.Context
import android.util.Log
import dev.mqttagent.companion.core.AlertSink
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.ConnPhase
import dev.mqttagent.companion.core.ConfigRepository
import dev.mqttagent.companion.core.ConnectionStatus
import dev.mqttagent.companion.core.MqttObserverEngine
import dev.mqttagent.companion.notify.NotificationGate
import dev.mqttagent.companion.notify.NotificationPauseGate
import dev.mqttagent.companion.security.ConfigValidation
import dev.mqttagent.companion.security.Pkcs12Manager
import dev.mqttagent.companion.security.Redactor
import dev.mqttagent.companion.security.TlsFactory
import dev.mqttagent.companion.security.charsToBytes
import org.eclipse.paho.mqttv5.client.IMqttToken
import org.eclipse.paho.mqttv5.client.MqttCallback
import org.eclipse.paho.mqttv5.client.MqttClient
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence
import org.eclipse.paho.mqttv5.common.MqttException
import org.eclipse.paho.mqttv5.common.MqttMessage
import org.eclipse.paho.mqttv5.common.packet.MqttProperties
import java.security.MessageDigest
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

private const val TAG = "ReadOnlyMqttClient"

/**
 * Read-only MQTT 5 observer (IN-13 v2 + 1.x 过渡双订).
 * 仅订阅（按 origin 白名单逐源 v2 主题 + 默认开启的 1.x 双订），绝不 publish、不设 Will，
 * 仅在去重持久化成功且 AlertSink 投递成功后才确认 QoS1（messageArrivedComplete）。
 * 单条 SUBACK 拒绝只禁用该过滤并记录诊断，绝不触发整链断开重连。
 */
class ReadOnlyMqttClient internal constructor(
    private val configRepo: ConfigRepository,
    @Volatile private var dedupe: DedupeStore,
    private val coalescer: BurstCoalescer = BurstCoalescer(),
    private val backoff: BackoffPolicy = BackoffPolicy(),
    private val pauseGate: NotificationPauseGate = NotificationPauseGate(),
    private val tlsFactory: TlsFactory = TlsFactory(),
) : MqttObserverEngine, ChildMqttSessionHooks {
    constructor(context: Context, configRepo: ConfigRepository) :
        this(configRepo, DedupeStore(context))

    private val lock = Any()
    @Volatile private var running = false
    @Volatile private var networkAvailable = true
    @Volatile private var client: MqttClient? = null
    @Volatile private var options: MqttConnectionOptions? = null
    @Volatile private var config: AppConfig? = null
    @Volatile private var filterConfig: FilterConfig? = null
    @Volatile private var sink: AlertSink? = null
    @Volatile private var passwordBytes: ByteArray? = null
    @Volatile private var executor: ScheduledExecutorService? = null
    @Volatile private var subscribed = false
    @Volatile private var reconnectScheduled = false
    @Volatile private var authBlocked = false
    @Volatile private var directStatusBusEnabled = true
    private val resubscribeRetry = SubscriptionRetryPolicy()
    private var attempt = 0
    private val ackBreaker = AckCircuitBreaker()
    private val poisonDrops = PoisonDropCounter()

    override fun setSharedDedupeStore(store: DedupeStore) {
        dedupe = store
    }

    override fun setDirectStatusBusEnabled(enabled: Boolean) {
        directStatusBusEnabled = enabled
    }

    override fun start(config: AppConfig, sink: AlertSink) {
        stop()
        val normalized = try {
            config.copy(
                serverOrigin = ConfigValidation.origin(config.serverOrigin).getOrThrow(),
                listenNamespace = ConfigValidation.namespace(config.listenNamespace).getOrThrow(),
                listenAgentId = ConfigValidation.agentId(config.listenAgentId).getOrThrow(),
            )
        } catch (t: Throwable) {
            publishStatus(ConnPhase.UNCONFIGURED, Redactor.throwable(t))
            return
        }
        if (normalized.mqttUsername.isBlank()) {
            publishStatus(ConnPhase.UNCONFIGURED, "缺少 MQTT 用户名")
            return
        }
        val passwordChars = configRepo.getMqttPassword()
        if (passwordChars == null || passwordChars.isEmpty()) {
            passwordChars?.fill('\u0000')
            publishStatus(ConnPhase.AUTH_ERROR, "缺少 MQTT 密码")
            return
        }
        val password = charsToBytes(passwordChars)
        passwordChars.fill('\u0000')
        val socketFactory = try {
            tlsFactory.createSocketFactory(
                configRepo.loadClientCertMaterial(),
                configRepo.loadCustomCaPem(),
                Pkcs12Manager.aliasFor(normalized.instanceId),
            )
        } catch (t: Throwable) {
            password.fill(0)
            publishStatus(ConnPhase.TLS_ERROR, Redactor.throwable(t))
            return
        }
        val clientId = ClientIdPolicy.resolve(normalized.clientId) {
            configRepo.ensureClientId()
        }
        val paho = try {
            MqttClient(normalized.wssUrl(), clientId, MemoryPersistence())
        } catch (t: Throwable) {
            password.fill(0)
            publishStatus(ConnPhase.ERROR, Redactor.throwable(t))
            return
        }
        val built = MqttSessionOptions.build(normalized, password, socketFactory)
        paho.setManualAcks(true)
        paho.setCallback(callback)
        val newExecutor = Executors.newSingleThreadScheduledExecutor { runnable ->
            Thread(runnable, "mqtt-observer-${normalized.instanceId}").apply { isDaemon = true }
        }
        synchronized(lock) {
            this.config = normalized
            filterConfig = FilterConfig(
                normalized.listenNamespace,
                normalized.listenAgentId,
                normalized.watchGroups,
                normalized.watchMentionAll,
                localInstanceId = normalized.instanceId.ifBlank { "local" },
                allowedOrigins = normalized.allowedOrigins,
                allowAnyOrigin = normalized.allowedOrigins.isEmpty(),
            )
            this.sink = sink
            client = paho
            options = built
            passwordBytes = password
            executor = newExecutor
            running = true
            networkAvailable = true
            attempt = 0
            subscribed = false
            reconnectScheduled = false
            authBlocked = false
            pauseGate.reset()
            resubscribeRetry.reset()
            ackBreaker.reset()
            poisonDrops.reset()
        }
        AppStateBus.updateNotificationPause(false)
        publishStatus(ConnPhase.CONNECTING, "正在连接…")
        newExecutor.execute { connectOnce() }
    }

    override fun stop() {
        val currentClient: MqttClient?
        val oldExecutor: ScheduledExecutorService?
        val oldPassword: ByteArray?
        synchronized(lock) {
            running = false
            subscribed = false
            reconnectScheduled = false
            authBlocked = false
            pauseGate.reset()
            resubscribeRetry.reset()
            currentClient = client
            oldExecutor = executor
            oldPassword = passwordBytes
            client = null
            options = null
            config = null
            filterConfig = null
            sink = null
            executor = null
            passwordBytes = null
        }
        oldPassword?.fill(0)
        runCatching { if (currentClient?.isConnected == true) currentClient.disconnectForcibly() }
        runCatching { currentClient?.close(true) }
        oldExecutor?.shutdownNow()
        AppStateBus.updateNotificationPause(false)
        publishStatus(ConnPhase.STOPPED, "已停止")
    }

    override fun onNetworkAvailable() {
        synchronized(lock) {
            networkAvailable = true
            if (!running || authBlocked || pauseGate.isPaused()) return
        }
        scheduleConnect(0L)
    }

    override fun onNetworkLost() {
        synchronized(lock) { networkAvailable = false }
        publishStatus(ConnPhase.NET_ERROR, "网络不可用")
    }

    override fun isRunning(): Boolean = running

    private fun scheduleConnect(delayMs: Long) {
        val exec = synchronized(lock) {
            if (!running || reconnectScheduled) return
            reconnectScheduled = true
            executor
        } ?: return
        runCatching {
            exec.schedule({
                synchronized(lock) { reconnectScheduled = false }
                connectOnce()
            }, delayMs, TimeUnit.MILLISECONDS)
        }.onFailure {
            synchronized(lock) { reconnectScheduled = false }
        }
    }

    private fun connectOnce() {
        val current = client ?: return
        if (!running || authBlocked || pauseGate.isPaused()) return
        if (current.isConnected) return
        if (!networkAvailable) {
            publishStatus(ConnPhase.NET_ERROR, "网络不可用")
            return
        }
        val attemptNo = synchronized(lock) { ++attempt }
        publishStatus(
            if (attemptNo <= 1) ConnPhase.CONNECTING else ConnPhase.RECONNECTING,
            "第 $attemptNo 次连接…",
        )
        val opts = options ?: return
        try {
            current.connect(opts)
            onConnected()
        } catch (t: Throwable) {
            if (!running) return
            val phase = StatusMapper.phaseFor(t)
            if (phase == ConnPhase.AUTH_ERROR) {
                synchronized(lock) { authBlocked = true }
            }
            publishStatus(phase, Redactor.throwable(t))
            if (phase != ConnPhase.AUTH_ERROR) {
                scheduleConnect(backoff.nextDelayMs(attemptNo))
            }
        }
    }

    private fun onConnected() {
        if (!running || pauseGate.isPaused()) return
        subscribeAll()
        val ready = ReconnectReadiness.onSubscribed(
            synchronized(lock) { subscribed },
        ) {
            synchronized(lock) { attempt = 0 }
        }
        if (ready) {
            publishStatus(ConnPhase.CONNECTED, "已连接")
        }
    }

    private fun subscribeAll() {
        if (pauseGate.isPaused()) return
        val current = client ?: return
        val cfg = config ?: return
        synchronized(lock) {
            if (subscribed) return
        }
        val summary = SubscriptionPlanner.run(
            SubscriptionPlanner.targets(cfg),
            TopicSubscribeSeam { topic, qos -> current.subscribe(topic, qos) },
        ) { target, rc, detail ->
            Log.w(TAG, "订阅过滤被拒已禁用：${target.topic} rc=$rc $detail")
        }
        synchronized(lock) {
            subscribed = summary.online
        }
        if (summary.online) {
            resubscribeRetry.reset()
            if (summary.hasFailures) {
                Log.w(TAG, "过渡双订部分过滤被拒已禁用 ${summary.failedReasonCodes.size} 条，核心订阅在线")
            }
        } else {
            publishStatus(ConnPhase.ERROR, "核心订阅均被拒（保持连接不断开，共 ${summary.failedReasonCodes.size} 条失败）")
            scheduleResubscribeRetry()
        }
    }

    /** P1-7：核心全拒后在保持现有 MQTT 连接不断开的前提下做有界退避重订（不在 SUBACK catch 内断连）。 */
    private fun scheduleResubscribeRetry() {
        synchronized(lock) {
            if (!running || subscribed) return
        }
        val delayMs = resubscribeRetry.scheduleNext() ?: return
        val exec = synchronized(lock) {
            if (!running || subscribed) null else executor
        }
        if (exec == null) {
            resubscribeRetry.onAttemptStart()
            return
        }
        runCatching {
            exec.schedule({
                resubscribeRetry.onAttemptStart()
                val shouldRun = synchronized(lock) {
                    running && !subscribed && !authBlocked && networkAvailable &&
                        !pauseGate.isPaused() && client?.isConnected == true
                }
                if (shouldRun) {
                    subscribeAll()
                    if (synchronized(lock) { subscribed }) {
                        attempt = 0
                        publishStatus(ConnPhase.CONNECTED, "已连接（核心订阅已恢复）")
                    }
                }
            }, delayMs, TimeUnit.MILLISECONDS)
        }.onFailure {
            resubscribeRetry.onAttemptStart()
        }
    }

    private fun handleMessage(topic: String, message: MqttMessage) {
        val cfg = filterConfig
        var ack = false
        var recordedId: String? = null
        var recordedOrigin: String? = null
        try {
            if (cfg == null) {
                ack = true
            } else {
                val result = EnvelopeFilter.classify(topic, message.payload, cfg)
                when (result.state) {
                    EnvelopeState.Accepted -> {
                        val alert = result.alert ?: throw IllegalStateException("缺少告警内容")
                        val origin = alert.originInstance.ifBlank { cfg.localInstanceId }
                        if (!dedupe.recordIfNew(alert.msgId, origin)) {
                            ack = dedupe.contains(alert.msgId, origin)
                        } else {
                            recordedId = alert.msgId
                            recordedOrigin = origin
                            val target = sink ?: throw IllegalStateException("AlertSink 未绑定")
                            val delivered = when (val emit = coalescer.offer(alert)) {
                                is CoalescedEmit.Single -> target.onAlert(emit.alert)
                                is CoalescedEmit.Summary -> target.onAlert(emit.alert)
                            }
                            if (delivered) {
                                ack = true
                            } else {
                                dedupe.forget(alert.msgId, origin)
                                recordedId = null
                                recordedOrigin = null
                                ack = false
                                pauseAlerts()
                            }
                        }
                    }
                    EnvelopeState.Ignore -> ack = true
                    EnvelopeState.DropPoison -> {
                        ack = true
                        val dropped = poisonDrops.record()
                        if (poisonDrops.shouldWarn(dropped)) Log.w(TAG, "丢弃畸形消息#$dropped: ${result.reason}")
                    }
                    EnvelopeState.DeferUnknown -> ack = onDeferred(topic, message)
                }
            }
        } catch (e: Exception) {
            recordedId?.let { id -> dedupe.forget(id, recordedOrigin.orEmpty()) }
            ack = onDeferred(topic, message)
        } finally {
            if (ack && message.qos > 0) {
                runCatching { client?.messageArrivedComplete(message.id, message.qos) }
            }
        }
    }

    /** DeferUnknown/异常：短窗去重 + 上限 3 次；达上限暂停提示升级并终态 ack 清理。 */
    private fun onDeferred(topic: String, message: MqttMessage): Boolean {
        val decision = ackBreaker.onDeferred(topic, message.payload)
        if (decision.action != AckCircuitBreaker.Action.TERMINAL) return false
        if (decision.shouldPause) pauseAlerts(AckCircuitBreaker.UPGRADE_REQUIRED_REASON)
        return true
    }

    /** M-09：通知不可投递时撤销 dedupe、不 ack、断线停订阅并上报暂停态；暂停期禁自动重连。 */
    private fun pauseAlerts(reason: String = NotificationGate.PAUSE_REASON) {
        val current: MqttClient?
        val newlyPaused: Boolean
        synchronized(lock) {
            newlyPaused = pauseGate.onDeliveryResult(false)
            subscribed = false
            current = client
        }
        if (!newlyPaused) return
        coalescer.reset()
        if (reason == NotificationGate.PAUSE_REASON) {
            AppStateBus.updateNotificationPause(true, NotificationGate.PAUSE_REASON)
        } else {
            AppStateBus.updateNotificationPause(true, reason)
        }
        publishStatus(ConnPhase.ERROR, reason)
        executor?.execute {
            if (pauseGate.isPaused()) runCatching { if (current?.isConnected == true) current.disconnectForcibly() }
        }
    }

    private fun publishStatus(phase: ConnPhase, detail: String) {
        val status = ConnectionStatus(phase, Redactor.redact(detail))
        if (directStatusBusEnabled) AppStateBus.updateConnection(status)
        runCatching { sink?.onConnectionStatus(status) }
    }

    private val callback = object : MqttCallback {
        override fun disconnected(response: MqttDisconnectResponse) {
            if (!running) return
            synchronized(lock) { subscribed = false }
            if (pauseGate.isPaused()) return
            val phase = StatusMapper.phaseForDisconnect(response.returnCode)
            if (phase == ConnPhase.AUTH_ERROR) {
                synchronized(lock) { authBlocked = true }
            }
            publishStatus(phase, "连接断开（${response.returnCode}）")
            if (phase != ConnPhase.AUTH_ERROR) {
                val attemptNo = synchronized(lock) { attempt }
                scheduleConnect(backoff.nextDelayMs(attemptNo))
            }
        }

        override fun mqttErrorOccurred(exception: MqttException) {
            if (!running) return
            val phase = StatusMapper.phaseFor(exception)
            if (phase == ConnPhase.AUTH_ERROR) {
                synchronized(lock) { authBlocked = true }
            }
            publishStatus(phase, Redactor.throwable(exception))
        }

        override fun messageArrived(topic: String, message: MqttMessage) = handleMessage(topic, message)

        override fun deliveryComplete(token: IMqttToken) = Unit

        override fun connectComplete(reconnect: Boolean, serverURI: String?) {
            if (running) onConnected()
        }

        override fun authPacketArrived(reasonCode: Int, properties: MqttProperties?) = Unit
    }
}

/**
 * PRE-10 纯 JVM 熔断器（零 Android 依赖，已合并回 ReadOnlyMqttClient.kt）。
 * 对 DeferUnknown / catch 异常按 `(topic, sha256(payload))` 计数：
 * 短窗去重不重复耗次数；默认 3 次达上限 TERMINAL；TTL 过期 + maxKeys 有界淘汰。
 */
internal class AckCircuitBreaker(
    private val maxAttempts: Int = 3,
    private val dedupeWindowMs: Long = 1_000L,
    private val entryTtlMs: Long = 300_000L,
    private val maxKeys: Int = 64,
    private val clock: () -> Long = { System.nanoTime() / 1_000_000L },
) {
    enum class Action { RETRY, TERMINAL }

    companion object {
        const val UPGRADE_REQUIRED_REASON =
            "收到当前版本不支持的协议消息，已暂停提醒收信，请升级应用后恢复"
    }

    data class Decision(
        val action: Action,
        val attempts: Int,
        val shouldPause: Boolean,
        val deduped: Boolean,
    )

    private data class Entry(
        var attempts: Int,
        var lastAttemptAtMs: Long,
        var lastSeenAtMs: Long,
    )

    private val lock = Any()
    private val entries = LinkedHashMap<String, Entry>()

    init {
        require(maxAttempts >= 1) { "maxAttempts 必须 >= 1" }
        require(dedupeWindowMs >= 0L) { "dedupeWindowMs 不得为负" }
        require(entryTtlMs > 0L) { "entryTtlMs 必须 > 0" }
        require(maxKeys >= 1) { "maxKeys 必须 >= 1" }
    }

    fun onDeferred(topic: String, payload: ByteArray, nowMs: Long = clock()): Decision =
        synchronized(lock) {
            prune(nowMs)
            val key = keyFor(topic, payload)
            val existing = entries[key]
            if (existing == null) {
                if (entries.size >= maxKeys) evictOldest()
                entries[key] = Entry(1, nowMs, nowMs)
                return decision(1)
            }
            existing.lastSeenAtMs = nowMs
            if (existing.attempts >= maxAttempts) {
                return Decision(Action.TERMINAL, existing.attempts, shouldPause = false, deduped = false)
            }
            val elapsed = nowMs - existing.lastAttemptAtMs
            if (elapsed in 0 until dedupeWindowMs) {
                return Decision(Action.RETRY, existing.attempts, shouldPause = false, deduped = true)
            }
            existing.attempts += 1
            existing.lastAttemptAtMs = nowMs
            return decision(existing.attempts)
        }

    /** 键 = topic + NUL + payload 的 SHA-256 小写十六进制（不落明文 payload）。 */
    fun keyFor(topic: String, payload: ByteArray): String {
        val digest = MessageDigest.getInstance("SHA-256")
        digest.update(topic.toByteArray(Charsets.UTF_8))
        digest.update(0.toByte())
        digest.update(payload)
        return digest.digest().joinToString("") { "%02x".format(it.toInt() and 0xFF) }
    }

    fun size(): Int = synchronized(lock) { entries.size }

    fun reset() = synchronized(lock) { entries.clear() }

    private fun decision(attempts: Int): Decision {
        val reached = attempts >= maxAttempts
        return Decision(
            action = if (reached) Action.TERMINAL else Action.RETRY,
            attempts = attempts,
            shouldPause = reached,
            deduped = false,
        )
    }

    private fun prune(nowMs: Long) {
        val iterator = entries.entries.iterator()
        while (iterator.hasNext()) {
            val entry = iterator.next().value
            if (nowMs - entry.lastSeenAtMs > entryTtlMs) iterator.remove()
        }
    }

    private fun evictOldest() {
        val oldestKey = entries.entries.minByOrNull { it.value.lastSeenAtMs }?.key ?: return
        entries.remove(oldestKey)
    }
}

/** DropPoison 有界计数 + 有界告警（默认封顶 9999，最多前 3 次与封顶时告警）。 */
internal class PoisonDropCounter(
    private val maxCount: Int = 9999,
    private val maxLogs: Int = 3,
) {
    private var count = 0

    init {
        require(maxCount >= 1) { "maxCount 必须 >= 1" }
        require(maxLogs >= 0) { "maxLogs 不得为负" }
    }

    @Synchronized
    fun record(): Int {
        if (count < maxCount) count += 1
        return count
    }

    fun shouldWarn(current: Int): Boolean = current <= maxLogs || current == maxCount

    @Synchronized
    fun reset() {
        count = 0
    }
}

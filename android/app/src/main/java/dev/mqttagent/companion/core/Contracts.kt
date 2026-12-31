package dev.mqttagent.companion.core

import android.content.Context
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

interface ConfigRepository {
    fun loadConfig(): AppConfig
    fun saveConfig(config: AppConfig): AppConfig
    fun getMqttPassword(): CharArray?
    fun saveMqttPassword(password: CharArray)
    fun clearMqttPassword()
    fun hasMqttPassword(): Boolean
    fun ensureClientId(): String
    fun importJsonConfig(rawJson: String): Result<AppConfig>
    fun loadClientCertMaterial(): ClientCertMaterial?
    fun loadCertMetadata(): CertMetadata?
    fun importPkcs12(p12Bytes: ByteArray, password: CharArray): Result<CertMetadata>
    fun clearClientCert()
    fun loadCustomCaPem(): String?
    fun saveCustomCaPem(pem: String): Result<Unit>
    fun clearCustomCaPem()
    fun validateNamespace(ns: String): Result<String>
    fun validateAgentId(id: String): Result<String>
    fun normalizeOrigin(raw: String): Result<String>

    // IN-13 多实例扩展：全部提供默认实现，既有单实例实现/测试假仓库零改动兼容。
    fun forInstance(instanceId: String): ConfigRepository = this
    fun getActiveInstanceId(): String = loadConfig().activeInstanceId
    fun setActiveInstanceId(instanceId: String): AppConfig? = null
    fun getMqttPasswordFor(instanceId: String): CharArray? = getMqttPassword()
    fun saveMqttPasswordFor(instanceId: String, password: CharArray) = saveMqttPassword(password)
    fun clearMqttPasswordFor(instanceId: String) = clearMqttPassword()
    fun hasMqttPasswordFor(instanceId: String): Boolean = hasMqttPassword()
    fun loadClientCertMaterialFor(instanceId: String): ClientCertMaterial? = loadClientCertMaterial()
    fun loadCertMetadataFor(instanceId: String): CertMetadata? = loadCertMetadata()
    fun importPkcs12For(
        instanceId: String,
        p12Bytes: ByteArray,
        password: CharArray,
    ): Result<CertMetadata> = importPkcs12(p12Bytes, password)
    fun clearClientCertFor(instanceId: String) = clearClientCert()
    fun loadCustomCaPemFor(instanceId: String): String? = loadCustomCaPem()
    fun saveCustomCaPemFor(instanceId: String, pem: String): Result<Unit> = saveCustomCaPem(pem)
    fun clearCustomCaPemFor(instanceId: String) = clearCustomCaPem()

    fun listInstanceConfigs(): List<InstanceConfig> {
        val cfg = loadConfig()
        return if (cfg.instances.isNotEmpty()) cfg.instances else listOf(cfg.toInstanceConfig())
    }

    fun saveInstanceConfig(profile: InstanceConfig): Result<AppConfig> =
        Result.failure(UnsupportedOperationException("多实例配置不受支持"))
}

interface AlertSink {
    /** M-09：仅返回 true 才允许 ack 并保留 dedupe；false 触发暂停态。 */
    fun onAlert(alert: IncomingAlert): Boolean
    fun onConnectionStatus(status: ConnectionStatus)
}

interface MqttObserverEngine {
    fun start(config: AppConfig, sink: AlertSink)
    fun stop()
    fun onNetworkAvailable()
    fun onNetworkLost()
    fun isRunning(): Boolean

    /** 轻量切换活跃视图实例（默认 no-op；多实例引擎 override 且绝不重启其它实例后台子连接）。 */
    fun setActiveInstance(instanceId: String): Boolean = false
}

interface ConnectionTesterPort {
    suspend fun testConnection(config: AppConfig, passwordOverride: CharArray? = null): TestConnResult
}

interface NotificationDispatcher {
    fun ensureChannels(context: Context)
    fun showAlert(context: Context, alert: IncomingAlert): Boolean
    fun showLocalTestAlert(context: Context): Boolean
}

interface ServiceBridge {
    fun startService(context: Context): Result<Unit>
    fun stopService(context: Context)
    fun restartService(context: Context): Result<Unit>
    fun isServiceRunning(): Boolean
    fun inspectKeepAlive(context: Context, config: AppConfig): KeepAliveSnapshot
    fun applyExcludeFromRecents(context: Context, exclude: Boolean)
    fun openKeepAliveChannelSettings(context: Context)
    fun openNotificationSettings(context: Context)
    fun openBatteryWhitelistSettings(context: Context)
    fun openAccessibilitySettings(context: Context)
    fun openAppDetailsSettings(context: Context)
}

object RouteConstants {
    const val CHANNEL_ALERTS = "mqtt_alerts_v1"
    const val CHANNEL_KEEPALIVE = "mqtt_keepalive_v1"
    const val EXTRA_TARGET_SPACE = "dev.mqttagent.companion.extra.TARGET_SPACE"
    const val EXTRA_OPEN_SETTINGS = "dev.mqttagent.companion.extra.OPEN_SETTINGS"
    const val EXTRA_TARGET_INSTANCE = "dev.mqttagent.companion.extra.TARGET_INSTANCE"
    const val EXTRA_TARGET_ROOM = "dev.mqttagent.companion.extra.TARGET_ROOM"
    const val DEEP_LINK_SCHEME = "mqttagent"
    const val DEEP_LINK_HOST_SPACE = "space"
    const val DEEP_LINK_HOST_V2 = "v2"
}

object AppStateBus {
    private val _connectionStatus = MutableStateFlow(ConnectionStatus(ConnPhase.UNCONFIGURED))
    val connectionStatus: StateFlow<ConnectionStatus> = _connectionStatus.asStateFlow()

    private val _configRevision = MutableStateFlow(0L)
    val configRevision: StateFlow<Long> = _configRevision.asStateFlow()

    private val _serviceRunning = MutableStateFlow(false)
    val serviceRunning: StateFlow<Boolean> = _serviceRunning.asStateFlow()

    private val _notificationPaused = MutableStateFlow(false)
    val notificationPaused: StateFlow<Boolean> = _notificationPaused.asStateFlow()

    private val _notificationPauseReason = MutableStateFlow("")
    val notificationPauseReason: StateFlow<String> = _notificationPauseReason.asStateFlow()

    fun updateConnection(status: ConnectionStatus) {
        _connectionStatus.value = status
    }

    fun updateConfigRevision(revision: Long) {
        _configRevision.value = revision
    }

    fun updateServiceRunning(running: Boolean) {
        _serviceRunning.value = running
    }

    fun updateNotificationPause(paused: Boolean, reason: String = "") {
        _notificationPaused.value = paused
        _notificationPauseReason.value = if (paused) reason else ""
    }
}

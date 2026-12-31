package dev.mqttagent.companion.core

import android.content.Context
import dev.mqttagent.companion.mqtt.ConnectionTester
import dev.mqttagent.companion.mqtt.MultiInstanceMqttEngine
import dev.mqttagent.companion.notify.AlertNotifier
import dev.mqttagent.companion.security.ConfigStore
import dev.mqttagent.companion.service.ServiceController

/**
 * Lightweight dependency container wiring concrete T1/T2/T3 implementations.
 * Safe no-op fallbacks remain until [init] (or [bindForTesting]) runs.
 */
object AppContainer {
    @Volatile
    private var initialized = false

    @Volatile
    var configRepository: ConfigRepository = NoOpConfigRepository
        private set

    @Volatile
    var mqttEngine: MqttObserverEngine = NoOpMqttObserverEngine
        private set

    @Volatile
    var connectionTester: ConnectionTesterPort = NoOpConnectionTester
        private set

    @Volatile
    var notificationDispatcher: NotificationDispatcher = NoOpNotificationDispatcher
        private set

    @Volatile
    var serviceBridge: ServiceBridge = NoOpServiceBridge
        private set

    fun init(context: Context) {
        if (initialized) return
        synchronized(this) {
            if (initialized) return
            val appCtx = context.applicationContext
            val store = ConfigStore(appCtx)
            configRepository = store
            mqttEngine = MultiInstanceMqttEngine(appCtx, store)
            connectionTester = ConnectionTester(store)
            notificationDispatcher = AlertNotifier()
            serviceBridge = ServiceController()
            initialized = true
        }
    }

    /** 取指定实例作用域的配置/凭据仓库（隔离口令、mTLS 证书与 CA）。 */
    fun configRepositoryFor(instanceId: String): ConfigRepository =
        configRepository.forInstance(instanceId)

    fun bindForTesting(
        configRepo: ConfigRepository = configRepository,
        engine: MqttObserverEngine = mqttEngine,
        tester: ConnectionTesterPort = connectionTester,
        notifier: NotificationDispatcher = notificationDispatcher,
        bridge: ServiceBridge = serviceBridge,
    ) {
        configRepository = configRepo
        mqttEngine = engine
        connectionTester = tester
        notificationDispatcher = notifier
        serviceBridge = bridge
        initialized = true
    }
}

private object NoOpConfigRepository : ConfigRepository {
    private var cfg = AppConfig()
    override fun loadConfig(): AppConfig = cfg
    override fun saveConfig(config: AppConfig): AppConfig {
        cfg = config.copy(configRevision = cfg.configRevision + 1L)
        AppStateBus.updateConfigRevision(cfg.configRevision)
        return cfg
    }
    override fun getMqttPassword(): CharArray? = null
    override fun saveMqttPassword(password: CharArray) {}
    override fun clearMqttPassword() {}
    override fun hasMqttPassword(): Boolean = false
    override fun ensureClientId(): String = "android-notify-00000000"
    override fun importJsonConfig(rawJson: String): Result<AppConfig> =
        Result.failure(UnsupportedOperationException("Not wired"))
    override fun loadClientCertMaterial(): ClientCertMaterial? = null
    override fun loadCertMetadata(): CertMetadata? = null
    override fun importPkcs12(p12Bytes: ByteArray, password: CharArray): Result<CertMetadata> =
        Result.failure(UnsupportedOperationException("Not wired"))
    override fun clearClientCert() {}
    override fun loadCustomCaPem(): String? = null
    override fun saveCustomCaPem(pem: String): Result<Unit> =
        Result.failure(UnsupportedOperationException("Not wired"))
    override fun clearCustomCaPem() {}
    override fun validateNamespace(ns: String): Result<String> = Result.success(ns)
    override fun validateAgentId(id: String): Result<String> = Result.success(id)
    override fun normalizeOrigin(raw: String): Result<String> = Result.success(raw)
}

private object NoOpMqttObserverEngine : MqttObserverEngine {
    override fun start(config: AppConfig, sink: AlertSink) {}
    override fun stop() {}
    override fun onNetworkAvailable() {}
    override fun onNetworkLost() {}
    override fun isRunning(): Boolean = false
}

private object NoOpConnectionTester : ConnectionTesterPort {
    override suspend fun testConnection(config: AppConfig, passwordOverride: CharArray?): TestConnResult =
        TestConnResult(false, TestConnCode.ERROR, "Not wired")
}

private object NoOpNotificationDispatcher : NotificationDispatcher {
    override fun ensureChannels(context: Context) {}
    override fun showAlert(context: Context, alert: IncomingAlert): Boolean = false
    override fun showLocalTestAlert(context: Context): Boolean = false
}

private object NoOpServiceBridge : ServiceBridge {
    override fun startService(context: Context): Result<Unit> = Result.success(Unit)
    override fun stopService(context: Context) {}
    override fun restartService(context: Context): Result<Unit> = Result.success(Unit)
    override fun isServiceRunning(): Boolean = false
    override fun inspectKeepAlive(context: Context, config: AppConfig): KeepAliveSnapshot =
        KeepAliveSnapshot(false, false, false, false, false, false, false, config.autoStartOnBoot)
    override fun applyExcludeFromRecents(context: Context, exclude: Boolean) {}
    override fun openKeepAliveChannelSettings(context: Context) {}
    override fun openNotificationSettings(context: Context) {}
    override fun openBatteryWhitelistSettings(context: Context) {}
    override fun openAccessibilitySettings(context: Context) {}
    override fun openAppDetailsSettings(context: Context) {}
}

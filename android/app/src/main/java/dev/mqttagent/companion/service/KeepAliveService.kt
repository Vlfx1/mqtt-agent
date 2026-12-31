package dev.mqttagent.companion.service

import android.app.ForegroundServiceStartNotAllowedException
import android.app.MissingForegroundServiceTypeException
import android.app.Notification
import android.app.PendingIntent
import android.app.Service
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import androidx.annotation.RequiresApi
import androidx.core.app.NotificationCompat
import androidx.core.app.ServiceCompat
import dev.mqttagent.companion.R
import dev.mqttagent.companion.core.AlertSink
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.ConnPhase
import dev.mqttagent.companion.core.ConnectionStatus
import dev.mqttagent.companion.core.IncomingAlert
import dev.mqttagent.companion.core.RouteConstants
import dev.mqttagent.companion.notify.AlertNotifier
import dev.mqttagent.companion.notify.NotificationChannels
import dev.mqttagent.companion.notify.NotificationGate
import dev.mqttagent.companion.ui.SettingsActivity

/**
 * T2 specialUse foreground keepalive service (spec §三 T2-2).
 *
 * The foreground promotion is the first action in both lifecycle entry points;
 * failure is downgraded into AppStateBus instead of crashing the process.
 */
class KeepAliveService : Service() {

    private var networkWatcher: NetworkWatcher? = null
    private var foregroundStarted = false

    @Volatile
    private var activeConfig: AppConfig? = null

    override fun onCreate() {
        super.onCreate()
        foregroundStarted = startForegroundSafely()
        if (!foregroundStarted) return
        markRunning(true)
        startEngineForConfig(forceRestart = false)
        startNetworkWatcher()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        foregroundStarted = startForegroundSafely()
        if (!foregroundStarted) return START_NOT_STICKY
        markRunning(true)
        val forceRestart =
            intent?.getBooleanExtra(EXTRA_FORCE_ENGINE_RESTART, false) == true
        startEngineForConfig(forceRestart)
        startNetworkWatcher()
        return START_STICKY
    }

    override fun onDestroy() {
        networkWatcher?.stop()
        networkWatcher = null
        AppContainer.mqttEngine.stop()
        activeConfig = null
        markRunning(false)
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun startForegroundSafely(): Boolean {
        NotificationChannels.ensureCreated(this)
        val notification = buildForegroundNotification()
        val started = try {
            if (Build.VERSION.SDK_INT >= 34) {
                startForegroundApi34(notification)
            } else {
                ServiceCompat.startForeground(
                    this,
                    NotificationChannels.KEEPALIVE_NOTIFICATION_ID,
                    notification,
                    0,
                )
                true
            }
        } catch (e: SecurityException) {
            reportForegroundFailure("前台服务权限被拒绝", e)
            false
        } catch (e: RuntimeException) {
            reportForegroundFailure("前台服务启动失败", e)
            false
        }
        if (!started) stopSelf()
        return started
    }

    @RequiresApi(34)
    private fun startForegroundApi34(notification: Notification): Boolean = try {
        ServiceCompat.startForeground(
            this,
            NotificationChannels.KEEPALIVE_NOTIFICATION_ID,
            notification,
            ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE,
        )
        true
    } catch (e: MissingForegroundServiceTypeException) {
        reportForegroundFailure("缺少 specialUse 前台服务类型", e)
        false
    } catch (e: ForegroundServiceStartNotAllowedException) {
        reportForegroundFailure("后台启动前台服务被拒绝", e)
        false
    } catch (e: SecurityException) {
        reportForegroundFailure("前台服务权限被拒绝", e)
        false
    }

    private fun reportForegroundFailure(detail: String, error: Throwable) {
        AppStateBus.updateConnection(
            ConnectionStatus(
                ConnPhase.ERROR,
                "$detail: ${error.javaClass.simpleName}",
            ),
        )
        markRunning(false)
    }

    private fun buildForegroundNotification(): Notification {
        val settingsIntent = Intent(this, SettingsActivity::class.java).apply {
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            putExtra(RouteConstants.EXTRA_OPEN_SETTINGS, true)
        }
        val settingsPending = PendingIntent.getActivity(
            this,
            SETTINGS_REQUEST_CODE,
            settingsIntent,
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
        return NotificationCompat.Builder(this, RouteConstants.CHANNEL_KEEPALIVE)
            .setSmallIcon(R.drawable.ic_stat_mqtt)
            .setContentTitle("mqtt-agent 后台保活")
            .setContentText("正在监听来信")
            .setContentIntent(settingsPending)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setShowWhen(false)
            .setForegroundServiceBehavior(NotificationCompat.FOREGROUND_SERVICE_IMMEDIATE)
            .addAction(R.drawable.ic_stat_mqtt, "设置", settingsPending)
            .build()
    }

    private fun startEngineForConfig(forceRestart: Boolean) {
        val config = safeConfig() ?: return
        if (!shouldStartEngine(config)) {
            AppContainer.mqttEngine.stop()
            activeConfig = null
            return
        }
        // M-09：通知不可投递时不订阅（避免静默吞信/未 ack 卡 inflight），恢复后由前台重连补投。
        if (!AlertNotifier.canDeliverAlerts(this)) {
            AppContainer.mqttEngine.stop()
            activeConfig = null
            AppStateBus.updateNotificationPause(true, NotificationGate.PAUSE_REASON)
            return
        }
        val running = AppContainer.mqttEngine.isRunning()
        if (!shouldRestartEngine(activeConfig, config, running, forceRestart)) return
        AppContainer.mqttEngine.stop()
        try {
            AppContainer.mqttEngine.start(config, buildAlertSink())
            activeConfig = config
        } catch (e: RuntimeException) {
            activeConfig = null
            AppStateBus.updateConnection(
                ConnectionStatus(
                    ConnPhase.ERROR,
                    "MQTT 引擎启动失败: ${e.javaClass.simpleName}",
                ),
            )
        }
    }

    private fun buildAlertSink(): AlertSink = object : AlertSink {
        override fun onAlert(alert: IncomingAlert): Boolean =
            AppContainer.notificationDispatcher.showAlert(this@KeepAliveService, alert)

        override fun onConnectionStatus(status: ConnectionStatus) {
            AppStateBus.updateConnection(status)
        }
    }

    private fun startNetworkWatcher() {
        if (networkWatcher != null) return
        networkWatcher = NetworkWatcher(
            context = this,
            onNetworkValidated = {
                val config = safeConfig()
                if (config != null && shouldStartEngine(config)) {
                    AppContainer.mqttEngine.onNetworkAvailable()
                }
            },
            onNetworkLost = { AppContainer.mqttEngine.onNetworkLost() },
        ).also { it.start() }
    }

    private fun safeConfig(): AppConfig? = try {
        AppContainer.configRepository.loadConfig()
    } catch (_: RuntimeException) {
        null
    }

    private fun markRunning(value: Boolean) {
        running = value
        AppStateBus.updateServiceRunning(value)
    }

    companion object {
        const val EXTRA_FORCE_ENGINE_RESTART =
            "dev.mqttagent.companion.extra.FORCE_ENGINE_RESTART"

        private const val SETTINGS_REQUEST_CODE = 2001

        @Volatile
        private var running = false

        fun isRunning(): Boolean = running

        fun shouldStartEngine(config: AppConfig): Boolean =
            config.isConfigured && config.serviceEnabled

        fun shouldRestartEngine(
            active: AppConfig?,
            next: AppConfig,
            running: Boolean,
            forceRestart: Boolean,
        ): Boolean {
            if (forceRestart) return true
            if (!running) return true
            val previous = active ?: return true
            return previous.configRevision != next.configRevision
        }

        fun foregroundTypeForSdk(sdkInt: Int): Int =
            if (sdkInt >= 34) ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE else 0
    }
}

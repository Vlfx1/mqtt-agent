package dev.mqttagent.companion.service

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import androidx.core.content.ContextCompat
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.ConnPhase
import dev.mqttagent.companion.core.ConnectionStatus

/**
 * T2 boot/upgrade recovery (spec §三 T2-3).
 *
 * Starts the keepalive service only when the user enabled auto-start, the service
 * is enabled, and a usable configuration exists. FGS start restrictions are
 * downgraded into AppStateBus rather than crashing the receiver.
 */
class BootReceiver : BroadcastReceiver() {

    override fun onReceive(context: Context, intent: Intent?) {
        val action = intent?.action ?: return
        if (action != Intent.ACTION_BOOT_COMPLETED &&
            action != Intent.ACTION_MY_PACKAGE_REPLACED
        ) {
            return
        }
        val config = try {
            AppContainer.configRepository.loadConfig()
        } catch (_: RuntimeException) {
            return
        }
        if (!shouldStart(config)) return
        try {
            ContextCompat.startForegroundService(
                context,
                Intent(context, KeepAliveService::class.java),
            )
        } catch (e: RuntimeException) {
            AppStateBus.updateConnection(
                ConnectionStatus(
                    ConnPhase.ERROR,
                    "开机自启失败: ${e.javaClass.simpleName}",
                ),
            )
        }
    }

    companion object {
        fun shouldStart(config: AppConfig): Boolean =
            config.autoStartOnBoot && config.serviceEnabled && config.isConfigured
    }
}

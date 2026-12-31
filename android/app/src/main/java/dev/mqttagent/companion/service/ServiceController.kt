package dev.mqttagent.companion.service

import android.app.ActivityManager
import android.content.ActivityNotFoundException
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.provider.Settings
import androidx.core.content.ContextCompat
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.KeepAliveSnapshot
import dev.mqttagent.companion.core.RouteConstants
import dev.mqttagent.companion.core.ServiceBridge

/**
 * T2 service bridge (spec §三 T2-5).
 *
 * Every settings jump has a full fallback chain so a ROM that ignores a specific
 * intent never leaves the user stranded: channel -> app notifications -> details,
 * battery request -> battery list -> details, accessibility -> details.
 */
class ServiceController : ServiceBridge {

    override fun startService(context: Context): Result<Unit> = try {
        ContextCompat.startForegroundService(
            context,
            Intent(context, KeepAliveService::class.java),
        )
        Result.success(Unit)
    } catch (e: SecurityException) {
        Result.failure(e)
    } catch (e: RuntimeException) {
        Result.failure(e)
    }

    override fun stopService(context: Context) {
        context.stopService(Intent(context, KeepAliveService::class.java))
        AppStateBus.updateServiceRunning(false)
    }

    override fun restartService(context: Context): Result<Unit> {
        if (!KeepAliveService.isRunning()) return startService(context)
        return try {
            val intent = Intent(context, KeepAliveService::class.java).apply {
                putExtra(KeepAliveService.EXTRA_FORCE_ENGINE_RESTART, true)
            }
            ContextCompat.startForegroundService(context, intent)
            Result.success(Unit)
        } catch (e: SecurityException) {
            Result.failure(e)
        } catch (e: RuntimeException) {
            Result.failure(e)
        }
    }

    override fun isServiceRunning(): Boolean = KeepAliveService.isRunning()

    override fun inspectKeepAlive(context: Context, config: AppConfig): KeepAliveSnapshot =
        KeepAliveInspector.inspect(context, config)

    override fun applyExcludeFromRecents(context: Context, exclude: Boolean) {
        try {
            val activityManager = context.getSystemService(ActivityManager::class.java) ?: return
            activityManager.appTasks.forEach { task ->
                try {
                    task.setExcludeFromRecents(exclude)
                } catch (_: RuntimeException) {
                    // Task vanished between enumeration and update.
                }
            }
        } catch (_: RuntimeException) {
            // ROM does not expose app tasks; nothing else to do.
        }
    }

    override fun openKeepAliveChannelSettings(context: Context) {
        val channelIntent = Intent(Settings.ACTION_CHANNEL_NOTIFICATION_SETTINGS).apply {
            putExtra(Settings.EXTRA_APP_PACKAGE, context.packageName)
            putExtra(Settings.EXTRA_CHANNEL_ID, RouteConstants.CHANNEL_KEEPALIVE)
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }
        if (!tryStart(context, channelIntent)) openNotificationSettings(context)
    }

    override fun openNotificationSettings(context: Context) {
        val intent = Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS).apply {
            putExtra(Settings.EXTRA_APP_PACKAGE, context.packageName)
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }
        if (!tryStart(context, intent)) openAppDetailsSettings(context)
    }

    override fun openBatteryWhitelistSettings(context: Context) {
        val requestIntent = Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS).apply {
            data = Uri.parse("package:${context.packageName}")
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }
        if (tryStart(context, requestIntent)) return
        val listIntent = Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS).apply {
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }
        if (!tryStart(context, listIntent)) openAppDetailsSettings(context)
    }

    override fun openAccessibilitySettings(context: Context) {
        val intent = Intent(Settings.ACTION_ACCESSIBILITY_SETTINGS).apply {
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }
        if (!tryStart(context, intent)) openAppDetailsSettings(context)
    }

    override fun openAppDetailsSettings(context: Context) {
        val intent = Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS).apply {
            data = Uri.parse("package:${context.packageName}")
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }
        tryStart(context, intent)
    }

    private fun tryStart(context: Context, intent: Intent): Boolean = try {
        context.startActivity(intent)
        true
    } catch (_: ActivityNotFoundException) {
        false
    } catch (_: SecurityException) {
        false
    } catch (_: RuntimeException) {
        false
    }

    companion object {
        fun settingsFallbackOrder(): List<String> = listOf(
            Settings.ACTION_CHANNEL_NOTIFICATION_SETTINGS,
            Settings.ACTION_APP_NOTIFICATION_SETTINGS,
            Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
        )
    }
}

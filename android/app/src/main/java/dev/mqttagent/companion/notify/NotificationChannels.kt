package dev.mqttagent.companion.notify

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.content.Context
import android.media.AudioAttributes
import android.media.RingtoneManager
import dev.mqttagent.companion.core.RouteConstants

/**
 * T2 dual-channel contract (spec §三 T2-1).
 *
 * Channel IDs and importance are immutable once created by the system: changing a
 * channel's meaning later requires a new ID. Keep the two specs pinned here so the
 * M2 red anchor can fail fast if either channel drifts.
 */
object NotificationChannels {
    const val GROUP_ALERTS = "grp_alerts"
    const val KEEPALIVE_NOTIFICATION_ID = 1001
    const val ALERTS_SUMMARY_ID = 1002
    const val LOCAL_TEST_ID = 1003

    data class ChannelSpec(
        val id: String,
        val name: String,
        val description: String,
        val importance: Int,
        val playSound: Boolean,
        val vibrate: Boolean,
        val showBadge: Boolean,
        val lockscreenVisibility: Int,
    )

    fun specs(): List<ChannelSpec> = listOf(
        ChannelSpec(
            id = RouteConstants.CHANNEL_ALERTS,
            name = "来信提醒（高优）",
            description = "高优先级来信提醒",
            importance = NotificationManager.IMPORTANCE_HIGH,
            playSound = true,
            vibrate = true,
            showBadge = true,
            lockscreenVisibility = Notification.VISIBILITY_PRIVATE,
        ),
        ChannelSpec(
            id = RouteConstants.CHANNEL_KEEPALIVE,
            name = "后台保活（静音）",
            description = "常驻前台服务通知，可单独关闭而不影响来信提醒",
            importance = NotificationManager.IMPORTANCE_MIN,
            playSound = false,
            vibrate = false,
            showBadge = false,
            lockscreenVisibility = Notification.VISIBILITY_SECRET,
        ),
    )

    fun ensureCreated(context: Context) {
        val notificationManager =
            context.getSystemService(NotificationManager::class.java) ?: return
        specs().forEach { spec ->
            val channel = NotificationChannel(spec.id, spec.name, spec.importance).apply {
                description = spec.description
                setShowBadge(spec.showBadge)
                lockscreenVisibility = spec.lockscreenVisibility
                if (spec.playSound) {
                    setSound(
                        RingtoneManager.getDefaultUri(RingtoneManager.TYPE_NOTIFICATION),
                        AudioAttributes.Builder()
                            .setUsage(AudioAttributes.USAGE_NOTIFICATION)
                            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
                            .build(),
                    )
                } else {
                    setSound(null, null)
                }
                enableVibration(spec.vibrate)
            }
            notificationManager.createNotificationChannel(channel)
        }
    }
}

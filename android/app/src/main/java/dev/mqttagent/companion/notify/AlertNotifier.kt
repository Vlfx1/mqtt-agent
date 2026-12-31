package dev.mqttagent.companion.notify

import android.annotation.SuppressLint
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.net.Uri
import androidx.core.app.NotificationCompat
import androidx.core.app.NotificationManagerCompat
import dev.mqttagent.companion.R
import dev.mqttagent.companion.core.IncomingAlert
import dev.mqttagent.companion.core.NotificationDispatcher
import dev.mqttagent.companion.core.RouteConstants
import dev.mqttagent.companion.security.ConfigValidation
import dev.mqttagent.companion.ui.MainActivity
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.OffsetDateTime

/**
 * T2 alert dispatcher (spec §三 T2-1) + IN-13 多实例通知 ID / 深链。
 *
 * - 通知 ID 为 `"$originInstance:$msgId"` SHA-256 前 4 字节映射至 `[10_000, Int.MAX_VALUE - 1024]` 并避开保留常量；
 * - 通知 data URI 与 PendingIntent requestCode 携带完整 `(instance, ns, seat/room)`，跨实例互不覆盖；
 * - taps go straight to MainActivity (no receiver/service trampoline).
 */
class AlertNotifier : NotificationDispatcher {

    override fun ensureChannels(context: Context) = NotificationChannels.ensureCreated(context)

    @SuppressLint("MissingPermission")
    override fun showAlert(context: Context, alert: IncomingAlert): Boolean {
        NotificationChannels.ensureCreated(context)
        if (!canDeliverAlerts(context)) return false
        val manager = NotificationManagerCompat.from(context)
        return try {
            manager.notify(
                notificationIdFor(alert.msgId, alert.originInstance),
                buildAlert(context, alert).build(),
            )
            manager.notify(
                NotificationChannels.ALERTS_SUMMARY_ID,
                buildSummary(context, alert).build(),
            )
            true
        } catch (_: SecurityException) {
            false
        }
    }

    @SuppressLint("MissingPermission")
    override fun showLocalTestAlert(context: Context): Boolean {
        NotificationChannels.ensureCreated(context)
        if (!canDeliverAlerts(context)) return false
        val notification = NotificationCompat.Builder(context, RouteConstants.CHANNEL_ALERTS)
            .setSmallIcon(R.drawable.ic_stat_mqtt)
            .setContentTitle("本地测试通知")
            .setContentText("通知通道工作正常（离线，不依赖 Broker）")
            .setCategory(NotificationCompat.CATEGORY_MESSAGE)
            .setPriority(NotificationCompat.PRIORITY_HIGH)
            .setVisibility(NotificationCompat.VISIBILITY_PRIVATE)
            .setAutoCancel(true)
            .setContentIntent(spacePendingIntent(context, DEFAULT_TEST_SPACE))
            .build()
        return try {
            NotificationManagerCompat.from(context)
                .notify(NotificationChannels.LOCAL_TEST_ID, notification)
            true
        } catch (_: SecurityException) {
            false
        }
    }

    private fun buildAlert(
        context: Context,
        alert: IncomingAlert,
    ): NotificationCompat.Builder {
        val builder = NotificationCompat.Builder(context, RouteConstants.CHANNEL_ALERTS)
            .setSmallIcon(R.drawable.ic_stat_mqtt)
            .setContentTitle(titleFor(alert))
            .setContentText(alert.bodyPreview)
            .setStyle(NotificationCompat.BigTextStyle().bigText(alert.bodyPreview))
            .setCategory(NotificationCompat.CATEGORY_MESSAGE)
            .setPriority(NotificationCompat.PRIORITY_HIGH)
            .setVisibility(NotificationCompat.VISIBILITY_PRIVATE)
            .setGroup(NotificationChannels.GROUP_ALERTS)
            .setAutoCancel(true)
            .setOnlyAlertOnce(true)
            .setShowWhen(true)
            .setWhen(parseTimestamp(alert.timestampIso))
            .setContentIntent(alertPendingIntent(context, alert))
        if (alert.coalescedCount > 1) builder.setNumber(alert.coalescedCount)
        return builder
    }

    private fun buildSummary(
        context: Context,
        alert: IncomingAlert,
    ): NotificationCompat.Builder =
        NotificationCompat.Builder(context, RouteConstants.CHANNEL_ALERTS)
            .setSmallIcon(R.drawable.ic_stat_mqtt)
            .setContentTitle("mqtt-agent 来信提醒")
            .setContentText("有新来信，点击查看")
            .setGroup(NotificationChannels.GROUP_ALERTS)
            .setGroupSummary(true)
            .setGroupAlertBehavior(NotificationCompat.GROUP_ALERT_CHILDREN)
            .setOnlyAlertOnce(true)
            .setAutoCancel(true)
            .setContentIntent(alertPendingIntent(context, alert))

    private fun alertPendingIntent(context: Context, alert: IncomingAlert): PendingIntent {
        val origin = alert.originInstance.ifBlank { "local" }
        val link = deepLinkForAlert(alert, origin)
        val isV2Group = link.startsWith("${RouteConstants.DEEP_LINK_SCHEME}://${RouteConstants.DEEP_LINK_HOST_V2}/group")
        val safeInstance = origin.takeIf { ConfigValidation.instanceId(it).isSuccess }
        val safeRoom = if (isV2Group) alert.room?.takeIf { ConfigValidation.room(it).isSuccess } else null
        val intent = Intent(context, MainActivity::class.java).apply {
            action = Intent.ACTION_VIEW
            data = Uri.parse(link)
            putExtra(RouteConstants.EXTRA_TARGET_SPACE, alert.namespace)
            if (safeInstance != null) putExtra(RouteConstants.EXTRA_TARGET_INSTANCE, safeInstance)
            if (safeRoom != null) putExtra(RouteConstants.EXTRA_TARGET_ROOM, safeRoom)
            addFlags(
                Intent.FLAG_ACTIVITY_NEW_TASK or
                    Intent.FLAG_ACTIVITY_SINGLE_TOP or
                    Intent.FLAG_ACTIVITY_CLEAR_TOP,
            )
        }
        return PendingIntent.getActivity(
            context,
            deepLinkRequestCode(link),
            intent,
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
    }

    private fun spacePendingIntent(context: Context, namespace: String): PendingIntent {
        val intent = Intent(context, MainActivity::class.java).apply {
            action = Intent.ACTION_VIEW
            data = Uri.parse(spaceDeepLink(namespace))
            putExtra(RouteConstants.EXTRA_TARGET_SPACE, namespace)
            addFlags(
                Intent.FLAG_ACTIVITY_NEW_TASK or
                    Intent.FLAG_ACTIVITY_SINGLE_TOP or
                    Intent.FLAG_ACTIVITY_CLEAR_TOP,
            )
        }
        return PendingIntent.getActivity(
            context,
            spaceRequestCode(namespace),
            intent,
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
    }

    companion object {
        private const val DEFAULT_TEST_SPACE = "public"
        const val NOTIFICATION_ID_FLOOR = 10_000
        const val NOTIFICATION_ID_UPPER_INCLUSIVE = Int.MAX_VALUE - 1024
        private const val NOTIFICATION_ID_SPAN: Long = 2_147_483_647L - 1024L - 10_000L + 1L
        private val RESERVED_IDS = setOf(
            1,
            2,
            NotificationChannels.KEEPALIVE_NOTIFICATION_ID,
            NotificationChannels.ALERTS_SUMMARY_ID,
            NotificationChannels.LOCAL_TEST_ID,
        )

        /** IN-13：对 `"$originInstance:$msgId"` 做 SHA-256 前 4 字节无符号映射到指定区间并避让保留 ID。 */
        fun notificationIdFor(msgId: String, originInstance: String = "local"): Int {
            val origin = originInstance.ifBlank { "local" }
            val hash = MessageDigest.getInstance("SHA-256")
                .digest("$origin:$msgId".toByteArray(Charsets.UTF_8))
            val u32 = ((hash[0].toLong() and 0xFFL) shl 24) or
                ((hash[1].toLong() and 0xFFL) shl 16) or
                ((hash[2].toLong() and 0xFFL) shl 8) or
                (hash[3].toLong() and 0xFFL)
            var id = (NOTIFICATION_ID_FLOOR.toLong() + (u32 % NOTIFICATION_ID_SPAN)).toInt()
            while (id in RESERVED_IDS) id += 1
            return id
        }

        fun deepLinkRequestCode(deepLink: String): Int =
            notificationIdFor("deeplink-request", deepLink)

        fun seatDeepLink(originInstance: String, namespace: String, seat: String): String {
            val iid = originInstance.ifBlank { "local" }
            require(ConfigValidation.instanceId(iid).isSuccess) { "非法 instance_id" }
            require(ConfigValidation.namespace(namespace).isSuccess) { "非法 namespace" }
            require(ConfigValidation.agentId(seat).isSuccess) { "非法 seat" }
            return "${RouteConstants.DEEP_LINK_SCHEME}://${RouteConstants.DEEP_LINK_HOST_V2}/seat" +
                "?instance=$iid&ns=${queryEncode(namespace)}&seat=${queryEncode(seat)}"
        }

        fun groupDeepLink(originInstance: String, namespace: String, room: String): String {
            val iid = originInstance.ifBlank { "local" }
            require(ConfigValidation.instanceId(iid).isSuccess) { "非法 instance_id" }
            require(ConfigValidation.namespace(namespace).isSuccess) { "非法 namespace" }
            require(ConfigValidation.room(room).isSuccess) { "非法 room" }
            return "${RouteConstants.DEEP_LINK_SCHEME}://${RouteConstants.DEEP_LINK_HOST_V2}/group" +
                "?instance=$iid&ns=${queryEncode(namespace)}&room=${queryEncode(room)}"
        }

        fun deepLinkForAlert(alert: IncomingAlert, fallbackInstance: String = "local"): String {
            val origin = alert.originInstance.ifBlank { fallbackInstance }.ifBlank { "local" }
            val precise = runCatching {
                if (alert.isGroup) {
                    groupDeepLink(origin, alert.namespace, alert.room ?: "default")
                } else {
                    seatDeepLink(origin, alert.namespace, alert.targetSeat.ifBlank { alert.sender })
                }
            }.getOrNull()
            // P2-5：1.x 非严格 v2 room（如大写）/seat 不抛 require 丢告警，降级安全 space 深链。
            return precise ?: spaceDeepLink(alert.namespace)
        }

        private fun queryEncode(value: String): String =
            URLEncoder.encode(value, StandardCharsets.UTF_8.name())

        fun spaceDeepLink(namespace: String): String {
            val encoded = URLEncoder.encode(namespace, StandardCharsets.UTF_8.name())
                .replace("+", "%20")
            return "${RouteConstants.DEEP_LINK_SCHEME}://" +
                "${RouteConstants.DEEP_LINK_HOST_SPACE}/$encoded"
        }

        fun spaceRequestCode(namespace: String): Int {
            val raw = namespace.hashCode().toLong() and 0x7FFFFFFFL
            return NOTIFICATION_ID_FLOOR + (raw % 1_000_000_000L).toInt()
        }

        fun titleFor(alert: IncomingAlert): String {
            val sender = if (alert.senderNs.isBlank() || alert.senderNs == alert.namespace) {
                alert.sender
            } else {
                "${alert.sender}@${alert.senderNs}"
            }
            val room = if (alert.isGroup && !alert.room.isNullOrBlank()) {
                " · #${alert.room}"
            } else {
                ""
            }
            val count = if (alert.coalescedCount > 1) "（${alert.coalescedCount} 条）" else ""
            return "$sender$room$count"
        }

        fun parseTimestamp(iso: String): Long = try {
            if (iso.isBlank()) {
                System.currentTimeMillis()
            } else {
                OffsetDateTime.parse(iso).toInstant().toEpochMilli()
            }
        } catch (_: Exception) {
            System.currentTimeMillis()
        }

        fun notificationsEnabled(context: Context): Boolean =
            NotificationManagerCompat.from(context).areNotificationsEnabled()

        /** M-09：应用级开关 + API 26+ CHANNEL_ALERTS importance 双重可用判定。 */
        fun canDeliverAlerts(context: Context): Boolean {
            val appEnabled = notificationsEnabled(context)
            if (!appEnabled) return false
            val manager = context.getSystemService(NotificationManager::class.java) ?: return false
            val channel = manager.getNotificationChannel(RouteConstants.CHANNEL_ALERTS)
            return NotificationGate.canDeliver(appEnabled, channel?.importance)
        }
    }
}

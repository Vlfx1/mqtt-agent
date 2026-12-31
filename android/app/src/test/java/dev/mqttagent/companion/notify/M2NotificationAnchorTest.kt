package dev.mqttagent.companion.notify

import android.app.Notification
import android.app.NotificationManager
import dev.mqttagent.companion.core.IncomingAlert
import dev.mqttagent.companion.core.RouteConstants
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.Instant

/**
 * M2 red anchor: dual-channel constants, notification ID determinism and the
 * per-space deep-link uniqueness contract. Breaking any of these turns this red.
 */
class M2NotificationAnchorTest {

    private val specs = NotificationChannels.specs()

    @Test
    fun channelIdsArePinnedToRouteConstants() {
        assertEquals(
            listOf(RouteConstants.CHANNEL_ALERTS, RouteConstants.CHANNEL_KEEPALIVE),
            specs.map { it.id },
        )
        assertEquals("mqtt_alerts_v1", RouteConstants.CHANNEL_ALERTS)
        assertEquals("mqtt_keepalive_v1", RouteConstants.CHANNEL_KEEPALIVE)
        assertEquals("grp_alerts", NotificationChannels.GROUP_ALERTS)
        assertEquals(2, specs.map { it.id }.toSet().size)
    }

    @Test
    fun alertsChannelIsHighPriorityWithSoundVibrationBadgeAndPrivateLockScreen() {
        val alerts = specs.single { it.id == RouteConstants.CHANNEL_ALERTS }
        assertEquals(NotificationManager.IMPORTANCE_HIGH, alerts.importance)
        assertTrue(alerts.playSound)
        assertTrue(alerts.vibrate)
        assertTrue(alerts.showBadge)
        assertEquals(Notification.VISIBILITY_PRIVATE, alerts.lockscreenVisibility)
    }

    @Test
    fun keepaliveChannelIsMinImportanceSilentWithoutBadge() {
        val keepalive = specs.single { it.id == RouteConstants.CHANNEL_KEEPALIVE }
        assertEquals(NotificationManager.IMPORTANCE_MIN, keepalive.importance)
        assertFalse(keepalive.playSound)
        assertFalse(keepalive.vibrate)
        assertFalse(keepalive.showBadge)
        assertNotEquals(RouteConstants.CHANNEL_ALERTS, RouteConstants.CHANNEL_KEEPALIVE)
    }

    @Test
    fun notificationIdIsDeterministicPositiveAndAvoidsReservedIds() {
        val samples = listOf(
            "a",
            "b",
            "deadbeef",
            "00000000-0000-0000-0000-000000000000",
            "msg-123",
        )
        samples.forEach { msgId ->
            val first = AlertNotifier.notificationIdFor(msgId)
            val second = AlertNotifier.notificationIdFor(msgId)
            assertEquals(first, second)
            assertTrue(first > 0)
            assertTrue(first >= 10_000)
            assertNotEquals(1, first)
            assertNotEquals(2, first)
            assertNotEquals(NotificationChannels.KEEPALIVE_NOTIFICATION_ID, first)
            assertNotEquals(NotificationChannels.ALERTS_SUMMARY_ID, first)
            assertNotEquals(NotificationChannels.LOCAL_TEST_ID, first)
        }
    }

    @Test
    fun differentMessagesMapToDifferentNotificationIds() {
        val ids = (1..50).map { AlertNotifier.notificationIdFor("msg-$it") }
        assertEquals(ids.size, ids.toSet().size)
    }

    @Test
    fun spaceDeepLinkIsExactAndEncoded() {
        assertEquals("mqttagent://space/public", AlertNotifier.spaceDeepLink("public"))
        assertEquals("mqttagent://space/a%20b", AlertNotifier.spaceDeepLink("a b"))
        assertFalse(AlertNotifier.spaceDeepLink("a b").contains(" "))
    }

    @Test
    fun spaceDeepLinksAreUniquePerNamespace() {
        val namespaces = listOf(
            "public",
            "private",
            "a b",
            "space/one",
            "空间",
            "ns-1",
            "ns_2",
        )
        val uris = namespaces.map { AlertNotifier.spaceDeepLink(it) }
        assertEquals(uris.size, uris.toSet().size)
        uris.forEach { assertTrue(it.startsWith("mqttagent://space/")) }
    }

    @Test
    fun titleCarriesSenderNamespaceRoomAndCoalescedCount() {
        val alert = IncomingAlert(
            msgId = "x",
            namespace = "public",
            sender = "zcode-main",
            senderNs = "mqtt-agent",
            room = "default",
            isGroup = true,
            bodyPreview = "hi",
            coalescedCount = 3,
        )
        assertEquals(
            "zcode-main@mqtt-agent · #default（3 条）",
            AlertNotifier.titleFor(alert),
        )
    }

    @Test
    fun titleOmitsDuplicateNamespaceAndRoomForDirectMessages() {
        val alert = IncomingAlert(
            msgId = "x",
            namespace = "public",
            sender = "human-user",
            senderNs = "public",
            bodyPreview = "hi",
        )
        assertEquals("human-user", AlertNotifier.titleFor(alert))
    }

    @Test
    fun timestampParsingHandlesZOffsetBlankAndMalformed() {
        val offsetTimestamp = "2026-12-14T18:48:41+08:00"
        val equivalentUtc = "2026-12-14T10:48:41Z"
        assertEquals(
            Instant.parse(equivalentUtc).toEpochMilli(),
            AlertNotifier.parseTimestamp(offsetTimestamp),
        )
        assertEquals(
            Instant.parse("2026-12-14T18:48:41Z").toEpochMilli(),
            AlertNotifier.parseTimestamp("2026-12-14T18:48:41Z"),
        )

        val before = System.currentTimeMillis()
        val blank = AlertNotifier.parseTimestamp("")
        val malformed = AlertNotifier.parseTimestamp("not-a-timestamp")
        val after = System.currentTimeMillis()
        assertTrue(blank in before..after)
        assertTrue(malformed in before..after)
    }
}

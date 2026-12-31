package dev.mqttagent.companion.service

import android.app.NotificationManager
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class KeepAliveInspectorTest {

    @Test
    fun channelImportanceNoneIsDisabled() {
        assertFalse(KeepAliveInspector.isChannelEnabled(null))
        assertFalse(KeepAliveInspector.isChannelEnabled(NotificationManager.IMPORTANCE_NONE))
        assertTrue(KeepAliveInspector.isChannelEnabled(NotificationManager.IMPORTANCE_MIN))
        assertTrue(KeepAliveInspector.isChannelEnabled(NotificationManager.IMPORTANCE_HIGH))
    }

    @Test
    fun accessibilityEnabledRequiresFlagAndComponentMatch() {
        val full = "dev.mqttagent.companion/" +
            "dev.mqttagent.companion.service.KeepAliveAccessibilityService"
        val short = "dev.mqttagent.companion/.service.KeepAliveAccessibilityService"
        assertTrue(
            KeepAliveInspector.isAccessibilityEnabled(
                1,
                "$full:com.other/.Svc",
                full,
                short,
            ),
        )
        assertTrue(
            KeepAliveInspector.isAccessibilityEnabled(
                1,
                "$short:com.other/.Svc",
                full,
                short,
            ),
        )
        assertFalse(
            KeepAliveInspector.isAccessibilityEnabled(0, full, full, short),
        )
        assertFalse(
            KeepAliveInspector.isAccessibilityEnabled(1, "com.other/.Svc", full, short),
        )
        assertFalse(
            KeepAliveInspector.isAccessibilityEnabled(1, null, full, short),
        )
    }
}

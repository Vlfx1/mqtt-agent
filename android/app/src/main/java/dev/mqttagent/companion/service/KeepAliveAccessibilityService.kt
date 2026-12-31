package dev.mqttagent.companion.service

import android.accessibilityservice.AccessibilityService
import android.view.accessibility.AccessibilityEvent

/**
 * Zero-privacy keepalive anchor (spec §三 T2-4).
 *
 * The service is intentionally empty: it never reads window content, never walks
 * node trees, and never receives third-party events because the XML config pins
 * packageNames to our own package. It exists only as a process-liveness anchor.
 */
class KeepAliveAccessibilityService : AccessibilityService() {

    override fun onAccessibilityEvent(event: AccessibilityEvent?) {
        // Intentionally empty: liveness anchor only.
    }

    override fun onInterrupt() {
        // Intentionally empty.
    }
}

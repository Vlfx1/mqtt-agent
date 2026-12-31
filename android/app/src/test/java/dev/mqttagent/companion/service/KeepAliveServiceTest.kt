package dev.mqttagent.companion.service

import dev.mqttagent.companion.core.AppConfig
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * P1-1 red anchor: config revision / forced restart decisions must be pure and
 * testable. A regression that stops honoring configRevision or the forced
 * restart flag turns these red.
 */
class KeepAliveServiceTest {

    private val base = AppConfig(
        serverOrigin = "https://example.com",
        mqttUsername = "alice",
        configRevision = 5L,
    )

    @Test
    fun sameRevisionDoesNotRestart() {
        assertFalse(
            KeepAliveService.shouldRestartEngine(
                active = base,
                next = base,
                running = true,
                forceRestart = false,
            ),
        )
    }

    @Test
    fun changedRevisionRestarts() {
        assertTrue(
            KeepAliveService.shouldRestartEngine(
                active = base,
                next = base.copy(configRevision = 6L),
                running = true,
                forceRestart = false,
            ),
        )
    }

    @Test
    fun forceRestartWinsEvenWithSameRevision() {
        assertTrue(
            KeepAliveService.shouldRestartEngine(
                active = base,
                next = base,
                running = true,
                forceRestart = true,
            ),
        )
    }

    @Test
    fun notRunningStarts() {
        assertTrue(
            KeepAliveService.shouldRestartEngine(
                active = base,
                next = base,
                running = false,
                forceRestart = false,
            ),
        )
    }

    @Test
    fun missingActiveConfigStarts() {
        assertTrue(
            KeepAliveService.shouldRestartEngine(
                active = null,
                next = base,
                running = true,
                forceRestart = false,
            ),
        )
    }
}

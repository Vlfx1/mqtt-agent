package dev.mqttagent.companion.security

import org.junit.Assert.assertEquals
import org.junit.Test

class CertExpiryTest {
    private val now = 1_800_000_000_000L
    private val day = 24L * 60L * 60L * 1000L

    @Test
    fun expiredAtOrBeforeNow() {
        assertEquals(CertValidity.EXPIRED, CertExpiry.status(now, now))
        assertEquals(CertValidity.EXPIRED, CertExpiry.status(now - 1L, now))
    }

    @Test
    fun expiringSoonWithinThirtyDays() {
        assertEquals(CertValidity.EXPIRING_SOON, CertExpiry.status(now + 1L, now))
        assertEquals(CertValidity.EXPIRING_SOON, CertExpiry.status(now + 30L * day, now))
    }

    @Test
    fun validBeyondThirtyDays() {
        assertEquals(CertValidity.VALID, CertExpiry.status(now + 30L * day + 1L, now))
        assertEquals(CertValidity.VALID, CertExpiry.status(now + 31L * day, now))
    }
}

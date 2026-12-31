package dev.mqttagent.companion.security

enum class CertValidity { VALID, EXPIRING_SOON, EXPIRED }

/** 批 42 T3：P12 证书有效期状态纯函数（nowMs 注入可测）。 */
object CertExpiry {
    const val EXPIRING_SOON_WINDOW_MS: Long = 30L * 24L * 60L * 60L * 1000L

    fun status(notAfterEpochMs: Long, nowMs: Long): CertValidity = when {
        notAfterEpochMs <= nowMs -> CertValidity.EXPIRED
        notAfterEpochMs - nowMs <= EXPIRING_SOON_WINDOW_MS -> CertValidity.EXPIRING_SOON
        else -> CertValidity.VALID
    }
}

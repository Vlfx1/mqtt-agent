package dev.mqttagent.companion.service

import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.CertMetadata
import dev.mqttagent.companion.core.ClientCertMaterial
import dev.mqttagent.companion.core.ConfigRepository
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

/**
 * 批 42 T3（V-4-4）：生命周期同步只读持久化开关并幂等 apply，绝不写配置。
 */
class RecentsExclusionTest {

    private class CountingConfigRepository(private var config: AppConfig) : ConfigRepository {
        var saveCount = 0
            private set

        override fun loadConfig(): AppConfig = config
        override fun saveConfig(config: AppConfig): AppConfig {
            saveCount += 1
            this.config = config
            return config
        }
        override fun getMqttPassword(): CharArray? = null
        override fun saveMqttPassword(password: CharArray) = Unit
        override fun clearMqttPassword() = Unit
        override fun hasMqttPassword(): Boolean = false
        override fun ensureClientId(): String = "android-notify-00000000"
        override fun importJsonConfig(rawJson: String): Result<AppConfig> =
            Result.failure(UnsupportedOperationException())
        override fun loadClientCertMaterial(): ClientCertMaterial? = null
        override fun loadCertMetadata(): CertMetadata? = null
        override fun importPkcs12(p12Bytes: ByteArray, password: CharArray): Result<CertMetadata> =
            Result.failure(UnsupportedOperationException())
        override fun clearClientCert() = Unit
        override fun loadCustomCaPem(): String? = null
        override fun saveCustomCaPem(pem: String): Result<Unit> =
            Result.failure(UnsupportedOperationException())
        override fun clearCustomCaPem() = Unit
        override fun validateNamespace(ns: String): Result<String> = Result.success(ns)
        override fun validateAgentId(id: String): Result<String> = Result.success(id)
        override fun normalizeOrigin(raw: String): Result<String> = Result.success(raw)
    }

    @Test
    fun syncAppliesPersistedTrueWithoutSaving() {
        val repo = CountingConfigRepository(AppConfig(excludeFromRecents = true))
        var applied: Boolean? = null
        RecentsExclusion.sync(
            readFlag = { repo.loadConfig().excludeFromRecents },
            apply = { applied = it },
        )
        assertEquals(true, applied)
        assertEquals(0, repo.saveCount)
    }

    @Test
    fun syncAppliesPersistedFalseWithoutSaving() {
        val repo = CountingConfigRepository(AppConfig(excludeFromRecents = false))
        var applied: Boolean? = null
        RecentsExclusion.sync(
            readFlag = { repo.loadConfig().excludeFromRecents },
            apply = { applied = it },
        )
        assertEquals(false, applied)
        assertEquals(0, repo.saveCount)
    }

    @Test
    fun syncIsIdempotentAcrossLifecycleCycles() {
        val repo = CountingConfigRepository(AppConfig(excludeFromRecents = true))
        val applied = mutableListOf<Boolean>()
        repeat(3) {
            RecentsExclusion.sync(
                readFlag = { repo.loadConfig().excludeFromRecents },
                apply = { applied += it },
            )
        }
        assertEquals(listOf(true, true, true), applied)
        assertEquals(0, repo.saveCount)
    }

    @Test
    fun syncSkipsApplyWhenReadFails() {
        var applied: Boolean? = null
        RecentsExclusion.sync(
            readFlag = { error("config unavailable") },
            apply = { applied = it },
        )
        assertNull(applied)
    }
}

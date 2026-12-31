package dev.mqttagent.companion.security

import dev.mqttagent.companion.core.AppConfig
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/** 批 44 T3 M-31：username 共享校验（JSON 导入 / 表单 / ConfigStore 同一口径）。 */
class M31UsernameValidationTest {
    @Test
    fun sharedValidatorEnforcesNonEmptyLengthAndNoWhitespaceOrControl() {
        assertEquals("alice", ConfigValidation.username("alice").getOrThrow())
        assertEquals("a".repeat(128), ConfigValidation.username("a".repeat(128)).getOrThrow())
        listOf("", "a".repeat(129), "a b", " alice", "alice ", "a\tb", "a\nb", "a\u0001b")
            .forEach { raw ->
                assertTrue("必须拒绝：${raw.take(20)}", ConfigValidation.username(raw).isFailure)
            }
    }

    @Test
    fun jsonParserUsesSharedUsernameValidator() {
        assertTrue(ConfigJsonParser.parse("""{"mqtt_username":"alice"}""").isSuccess)
        listOf("\"a b\"", "\" alice\"", "\"a\\tb\"", "\"${"a".repeat(129)}\"")
            .forEach { raw ->
                assertTrue("JSON 必须拒绝：$raw", ConfigJsonParser.parse("{\"mqtt_username\":$raw}").isFailure)
            }
        val parser = source("src/main/java/dev/mqttagent/companion/security/ConfigJsonParser.kt")
        assertTrue(parser.contains("ConfigValidation.username(it).getOrThrow()"))
    }

    @Test
    fun configStoreAndFormShareValidator() {
        val kv = MemoryKeyValueStore()
        val store = ConfigStore(
            kv,
            MemoryFileStore(),
            KeystoreCrypto(FakeSecretKeyProvider()),
            Pkcs12Manager(),
        )
        val valid = AppConfig(
            serverOrigin = "https://example.com",
            mqttUsername = "alice",
            listenNamespace = "public",
            listenAgentId = "human-user",
        )
        assertTrue(store.saveConfig(valid).mqttUsername == "alice")
        assertThrows(IllegalArgumentException::class.java) {
            store.saveConfig(valid.copy(mqttUsername = "a b"))
        }
        val form = source("src/main/java/dev/mqttagent/companion/ui/SettingsConfigForm.kt")
        assertTrue(form.contains("val usernameResult = ConfigValidation.username(username)"))
        assertTrue(form.contains("if (usernameResult.isFailure) return failMessage("))
        val storeSrc = source("src/main/java/dev/mqttagent/companion/security/ConfigStore.kt")
        assertTrue(storeSrc.contains("ConfigValidation.username(config.mqttUsername).getOrThrow()"))
    }

    private fun source(relative: String): String {
        val cwd = File(System.getProperty("user.dir") ?: ".")
        val roots = generateSequence(cwd) { it.parentFile }.take(4).toList()
        val candidates = roots.flatMap { root ->
            listOf(File(root, relative), File(root, "app/$relative"), File(root, "android/app/$relative"))
        }
        return candidates.firstOrNull { it.isFile }
            ?.readText(Charsets.UTF_8)
            ?: error("source not found: $relative (cwd=$cwd)")
    }
}

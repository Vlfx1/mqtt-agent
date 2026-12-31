package dev.mqttagent.companion.security

import dev.mqttagent.companion.core.AppConfig
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test
import java.nio.file.Files

class ConfigStoreTest {
    private val kv = MemoryKeyValueStore()
    private val files = MemoryFileStore()
    private val store = ConfigStore(
        kv,
        files,
        KeystoreCrypto(FakeSecretKeyProvider()),
        Pkcs12Manager(),
    )

    private fun validConfig() = AppConfig(
        serverOrigin = "https://example.com",
        mqttUsername = "alice",
        listenNamespace = "public",
        listenAgentId = "human-user",
    )

    @Test
    fun saveLoadAndStableClientId() {
        val first = store.saveConfig(validConfig())
        assertTrue(first.clientId.matches(Regex("^android-notify-[0-9a-f]{8}$")))
        assertEquals(1L, first.configRevision)
        val second = store.saveConfig(first.copy(mqttUsername = "bob"))
        assertEquals(first.clientId, second.clientId)
        assertEquals(2L, second.configRevision)
        assertEquals("bob", store.loadConfig().mqttUsername)
        assertEquals(first.clientId, store.ensureClientId())
    }

    @Test
    fun passwordIsEncryptedAndZeroed() {
        val password = "p@ss".toCharArray()
        store.saveMqttPassword(password)
        assertTrue("入参口令必须清零", password.all { it == '\u0000' })
        assertTrue(store.hasMqttPassword())
        val loaded = store.getMqttPassword()
        assertNotNull(loaded)
        assertEquals("p@ss", String(loaded!!))
        loaded.fill('\u0000')
        assertFalse(kv.getString("mqtt_password_enc")!!.contains("p@ss"))
    }

    @Test
    fun jsonImportIsAtomicAndMerges() {
        store.saveConfig(validConfig())
        store.saveMqttPassword("old".toCharArray())
        val before = store.loadConfig()

        val failed = store.importJsonConfig("""{"listen_ns":"bad+ns","mqtt_password":"new"}""")
        assertTrue(failed.isFailure)
        assertEquals(before, store.loadConfig())
        assertEquals("old", String(store.getMqttPassword()!!))

        val ok = store.importJsonConfig(
            """{"mqtt_username":"bob","listen_ns":"public","watch_groups":false}""",
        ).getOrThrow()
        assertEquals("bob", ok.mqttUsername)
        assertEquals(false, ok.watchGroups)
        assertEquals("https://example.com", ok.serverOrigin)
    }

    @Test
    fun pkcs12ImportFailureKeepsPreviousCertificate() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val p12 = Pkcs12Fixture.create()
        val first = store.importPkcs12(p12, Pkcs12Fixture.PASSWORD.toCharArray()).getOrThrow()
        assertNotNull(store.loadClientCertMaterial())

        val failed = store.importPkcs12(p12, "wrong".toCharArray())
        assertTrue(failed.isFailure)
        assertEquals(first, store.loadCertMetadata())
        assertNotNull("失败导入不得覆写旧证", store.loadClientCertMaterial())

        store.clearClientCert()
        assertNull(store.loadCertMetadata())
        assertNull(store.loadClientCertMaterial())
    }

    @Test
    fun customCaIsValidatedAndEncrypted() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val pem = Pkcs12Fixture.pemOf(Pkcs12Fixture.create())
        assertTrue(store.saveCustomCaPem(pem).isSuccess)
        assertEquals(pem, store.loadCustomCaPem())
        assertTrue(store.saveCustomCaPem("not a pem").isFailure)
        store.clearCustomCaPem()
        assertNull(store.loadCustomCaPem())
    }

    @Test
    fun p12WriteFailureKeepsPreviousCertificate() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val failingFiles = object : FileStore {
            val delegate = MemoryFileStore()
            var failWrites = false
            override fun read(name: String): ByteArray? = delegate.read(name)
            override fun writeAtomic(name: String, bytes: ByteArray) {
                if (failWrites) throw java.io.IOException("disk full")
                delegate.writeAtomic(name, bytes)
            }
            override fun delete(name: String) = delegate.delete(name)
        }
        val local = ConfigStore(
            MemoryKeyValueStore(),
            failingFiles,
            KeystoreCrypto(FakeSecretKeyProvider()),
            Pkcs12Manager(),
        )
        val first = local.importPkcs12(
            Pkcs12Fixture.create(), Pkcs12Fixture.PASSWORD.toCharArray(),
        ).getOrThrow()
        failingFiles.failWrites = true
        assertTrue(
            local.importPkcs12(
                Pkcs12Fixture.create(), Pkcs12Fixture.PASSWORD.toCharArray(),
            ).isFailure,
        )
        assertEquals(first, local.loadCertMetadata())
        assertNotNull(local.loadClientCertMaterial())
    }

    @Test
    fun clearClientCertFailsWhenDeleteLeavesFileBehind() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val stuckFiles = object : FileStore {
            val delegate = MemoryFileStore()
            override fun read(name: String): ByteArray? = delegate.read(name)
            override fun writeAtomic(name: String, bytes: ByteArray) =
                delegate.writeAtomic(name, bytes)
            override fun delete(name: String) { /* simulated delete failure */ }
        }
        val local = ConfigStore(
            MemoryKeyValueStore(),
            stuckFiles,
            KeystoreCrypto(FakeSecretKeyProvider()),
            Pkcs12Manager(),
        )
        local.importPkcs12(
            Pkcs12Fixture.create(), Pkcs12Fixture.PASSWORD.toCharArray(),
        ).getOrThrow()
        val error = assertThrows(IllegalStateException::class.java) {
            local.clearClientCert()
        }
        assertTrue(error.message!!.contains("删除"))
        assertNotNull(local.loadCertMetadata())
        assertNotNull(local.loadClientCertMaterial())
    }
}

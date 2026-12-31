package dev.mqttagent.companion.security

import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.InstanceConfig
import dev.mqttagent.companion.core.TestConnCode
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.security.KeyStore

class MultiInstanceConfigMigrationTest {

    private class Harness {
        val kv = MemoryKeyValueStore()
        val files = MemoryFileStore()
        val crypto = KeystoreCrypto(FakeSecretKeyProvider())
        val store = ConfigStore(kv, files, crypto, Pkcs12Manager())
    }

    private fun validConfig(instanceId: String = "local", origin: String = "https://example.com") =
        AppConfig(
            serverOrigin = origin,
            mqttUsername = "alice",
            listenNamespace = "public",
            listenAgentId = "human-user",
            instanceId = instanceId,
        )

    @Test
    fun ipv6OriginNormalizationAndRejectionBoundaries() {
        assertEquals("https://[::1]", ConfigValidation.origin("https://[::1]").getOrThrow())
        assertEquals("https://[2001:db8::1]", ConfigValidation.origin("https://[2001:DB8::1]:443/").getOrThrow())
        assertEquals("https://[2001:db8::1]:8443", ConfigValidation.origin("https://[2001:db8::1]:8443/").getOrThrow())
        assertEquals("https://example.com", ConfigValidation.origin("https://Example.com").getOrThrow())
        listOf(
            "https://[::1", "https://[]", "https://[::1]extra", "https://[zz::1]", "https://[127.0.0.1]",
            "https://::1", "https://[::1]:0", "https://[::1]:65536", "https://[::1]/path",
        ).forEach { raw ->
            assertTrue("非法 origin 须拒：$raw", ConfigValidation.origin(raw).isFailure)
        }
        val cfg = AppConfig(serverOrigin = "https://[2001:db8::1]:8443")
        assertEquals("wss://[2001:db8::1]:8443/mqtt", cfg.wssUrl())
    }

    @Test
    fun tlsSniSkippedForIpLiteralsAndPerInstanceAliasKeyManager() {
        assertEquals("example.com", TlsFactory.sniHostFor("Example.COM"))
        assertNull(TlsFactory.sniHostFor("::1"))
        assertNull(TlsFactory.sniHostFor("[2001:db8::1]"))
        assertNull(TlsFactory.sniHostFor("127.0.0.1"))
        assertNull(TlsFactory.sniHostFor(""))

        val p12 = Pkcs12Fixture.create()
        val material = Pkcs12Manager()
            .parse(p12, Pkcs12Fixture.PASSWORD.toCharArray()).getOrThrow()
        val factory = TlsFactory { KeyStore.getInstance("PKCS12").apply { load(null, null) } }
        val alias = Pkcs12Manager.aliasFor("inst-a")
        assertNotNull(factory.keyManagers(material, alias))
        assertNotNull(factory.createSocketFactory(material, Pkcs12Fixture.pemOf(p12), alias))
    }

    @Test
    fun v1ToV2MigrationPreservesPasswordCertRevisionAndBackupNonOverwrite() {
        val h = Harness()
        val p12 = Pkcs12Fixture.create()
        h.store.saveMqttPassword("v1-secret-pw".toCharArray())
        val certMeta = h.store.importPkcs12(p12, Pkcs12Fixture.PASSWORD.toCharArray()).getOrThrow()
        h.kv.edit { e ->
            e.putString("server_origin", "https://example.com:8443")
            e.putString("mqtt_username", "legacy-user")
            e.putString("listen_ns", "org/proj")
            e.putString("listen_agent", "human-user")
            e.putLong("config_revision", 7L)
        }
        assertEquals(0L, h.kv.getLong("config_schema_version", 0L))

        val migrated = h.store.loadConfig()
        assertEquals(2, migrated.configSchemaVersion)
        assertTrue(migrated.dualSubscribeLegacyV1)
        assertEquals("https://example.com:8443", migrated.serverOrigin)
        assertEquals("legacy-user", migrated.mqttUsername)
        assertEquals("org/proj", migrated.listenNamespace)
        assertEquals(7L, migrated.configRevision)
        assertEquals(1, migrated.instances.size)
        assertEquals(2L, h.kv.getLong("config_schema_version", 0L))
        assertEquals("v1-secret-pw", String(h.store.getMqttPassword()!!))
        assertEquals(certMeta, h.store.loadCertMetadata())
        assertNotNull(h.store.loadClientCertMaterial())

        val backup1 = h.kv.getString("config_v1_backup_json")
        assertNotNull(backup1)
        assertTrue(backup1!!.contains("legacy-user"))
        // 二次读取幂等且不覆盖首版备份。
        val again = h.store.loadConfig()
        assertEquals(migrated, again)
        assertEquals(backup1, h.kv.getString("config_v1_backup_json"))
        assertEquals("v1-secret-pw", String(h.store.getMqttPassword()!!))
        assertEquals(certMeta, h.store.loadCertMetadata())
    }

    @Test
    fun corruptDeclaredV2OrUnknownSchemaFailsClosedNeverFallsBackToV1() {
        val h = Harness()
        h.kv.edit { e ->
            e.putString("server_origin", "https://v1-should-not-be-used.example")
            e.putString("mqtt_username", "v1user")
            e.putLong("config_schema_version", 2L)
            e.putString("instances_json", "{broken-json")
        }
        assertThrows(IllegalStateException::class.java) { h.store.loadConfig() }

        h.kv.edit { e -> e.putString("instances_json", "[{\"instance_id\":\"BAD_ID\"}]") }
        assertTrue(runCatching { h.store.loadConfig() }.isFailure)

        h.kv.edit { e -> e.putLong("config_schema_version", 99L) }
        assertThrows(IllegalStateException::class.java) { h.store.loadConfig() }
    }

    @Test
    fun dualSubscribeDefaultsTrueAndPersistsToggleToV2Kv() {
        val h = Harness()
        assertTrue(h.store.loadConfig().dualSubscribeLegacyV1)
        h.store.saveConfig(validConfig().copy(dualSubscribeLegacyV1 = false))
        assertFalse(h.store.loadConfig().dualSubscribeLegacyV1)
        val reopened = ConfigStore(h.kv, h.files, KeystoreCrypto(FakeSecretKeyProvider()))
        assertFalse(reopened.loadConfig().dualSubscribeLegacyV1)
        assertEquals(2L, h.kv.getLong("config_schema_version", 0L))
    }

    @Test
    fun multiInstanceCrudActiveSwitchPersistsAndScopedClientIdsDistinct() {
        val h = Harness()
        h.store.saveInstanceConfig(InstanceConfig(instanceId = "inst-a", serverOrigin = "https://a.example", mqttUsername = "ua"))
        h.store.saveInstanceConfig(InstanceConfig(instanceId = "inst-b", serverOrigin = "https://[2001:db8::9]", mqttUsername = "ub", allowedOrigins = listOf("peer-1")))
        assertEquals(2, h.store.listInstanceConfigs().size)

        val switched = h.store.setActiveInstanceId("inst-b")
        assertNotNull(switched)
        assertEquals("inst-b", h.store.getActiveInstanceId())
        assertEquals("https://[2001:db8::9]", h.store.loadConfig().serverOrigin)
        assertEquals("inst-b", h.store.loadConfig().instanceId)
        assertNull(h.store.setActiveInstanceId("inst-missing"))

        val reopened = ConfigStore(h.kv, h.files, KeystoreCrypto(FakeSecretKeyProvider()))
        assertEquals("inst-b", reopened.getActiveInstanceId())
        assertEquals("inst-b", reopened.loadConfig().activeInstanceId)

        val repoA = h.store.forInstance("inst-a")
        val repoB = h.store.forInstance("inst-b")
        assertEquals("https://a.example", repoA.loadConfig().serverOrigin)
        assertEquals("https://[2001:db8::9]", repoB.loadConfig().serverOrigin)
        assertNotEquals(repoA.ensureClientId(), repoB.ensureClientId())
        assertTrue(repoA.ensureClientId().matches(Regex("^android-notify-[0-9a-f]{8}$")))
    }

    @Test
    fun perInstancePasswordAADIsolationAndInputZeroing() {
        val h = Harness()
        val pwA = "pass-A-secret".toCharArray()
        val pwB = "pass-B-secret".toCharArray()
        h.store.saveMqttPasswordFor("inst-a", pwA)
        h.store.saveMqttPasswordFor("inst-b", pwB)
        assertTrue(pwA.all { it == '\u0000' })
        assertTrue(pwB.all { it == '\u0000' })
        assertEquals("pass-A-secret", String(h.store.getMqttPasswordFor("inst-a")!!))
        assertEquals("pass-B-secret", String(h.store.getMqttPasswordFor("inst-b")!!))
        assertNull(h.store.getMqttPassword())

        val keyA = ConfigStore.passwordKeyForSlot("inst-a")
        val keyB = ConfigStore.passwordKeyForSlot("inst-b")
        val blobA = h.kv.getString(keyA)!!
        val blobB = h.kv.getString(keyB)!!
        assertFalse(blobA.contains("pass-A-secret"))
        assertNotEquals(blobA, blobB)
        // 把 B 的密文搬到 A 的键下：AAD 绑定槽位导致解密 fail-closed 返回 null，绝不串口令。
        h.kv.edit { it.putString(keyA, blobB) }
        assertNull(h.store.getMqttPasswordFor("inst-a"))
        assertEquals("pass-B-secret", String(h.store.getMqttPasswordFor("inst-b")!!))
        h.store.clearMqttPasswordFor("inst-a")
        assertFalse(h.store.hasMqttPasswordFor("inst-a"))
        assertTrue(h.store.hasMqttPasswordFor("inst-b"))
    }

    @Test
    fun perInstancePkcs12IsolationAliasAndAADFileSwapProtection() {
        val h = Harness()
        val p12A = Pkcs12Fixture.create()
        val p12B = Pkcs12Fixture.create()
        val passA = Pkcs12Fixture.PASSWORD.toCharArray()
        val passB = Pkcs12Fixture.PASSWORD.toCharArray()
        val metaA = h.store.importPkcs12For("inst-a", p12A, passA).getOrThrow()
        val metaB = h.store.importPkcs12For("inst-b", p12B, passB).getOrThrow()
        assertTrue(passA.all { it == '\u0000' })
        assertTrue(passB.all { it == '\u0000' })
        assertNotEquals(metaA.sha256Fingerprint, metaB.sha256Fingerprint)
        assertEquals(metaA, h.store.loadCertMetadataFor("inst-a"))
        assertEquals(metaB, h.store.loadCertMetadataFor("inst-b"))
        assertNull("实例证书不得写入默认槽位", h.store.loadCertMetadata())

        val metaDefault = h.store.importPkcs12(p12A, Pkcs12Fixture.PASSWORD.toCharArray()).getOrThrow()
        // 失败导入不覆盖目标实例已有证书
        assertTrue(h.store.importPkcs12For("inst-b", p12B, "wrong".toCharArray()).isFailure)
        assertEquals(metaB, h.store.loadCertMetadataFor("inst-b"))

        h.store.clearClientCertFor("inst-a")
        assertNull(h.store.loadCertMetadataFor("inst-a"))
        assertEquals(metaB, h.store.loadCertMetadataFor("inst-b"))
        assertEquals(metaDefault, h.store.loadCertMetadata())

        // AAD 文件级防串：交换两实例密文文件后解密 fail-closed 返回 null。
        val nameB = ConfigStore.certFileForSlot("inst-b")
        val fileA = ConfigStore.certFileForSlot("inst-a")
        // 重新导入 A 后再交换 A/B 密文文件
        h.store.importPkcs12For("inst-a", p12A, Pkcs12Fixture.PASSWORD.toCharArray())
        val bytesA = h.files.read(fileA)!!
        val bytesB = h.files.read(nameB)!!
        h.files.writeAtomic(fileA, bytesB)
        assertNull(h.store.loadClientCertMaterialFor("inst-a"))
        assertNull(h.store.loadCertMetadataFor("inst-a"))
        h.files.writeAtomic(fileA, bytesA)
        assertEquals(metaA, h.store.loadCertMetadataFor("inst-a"))

        assertEquals("mqttagent-client-inst-a", Pkcs12Manager.aliasFor("inst-a"))
        assertTrue(Pkcs12Manager.aliasFor("inst-b").contains("inst-b"))
        assertNotEquals(Pkcs12Manager.aliasFor("inst-a"), Pkcs12Manager.aliasFor("inst-b"))
        assertTrue(runCatching { Pkcs12Manager.aliasFor("inst_a") }.isFailure)
        assertTrue(runCatching { Pkcs12Manager.aliasFor("BAD") }.isFailure)
    }

    @Test
    fun configJsonInstancesWhitelistValidationAndAtomicImport() {
        assertTrue(ConfigJsonParser.parse("""{"instances":[{"instance_id":"inst-a","evil":1}]}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"instances":[{"instance_id":"inst-a","p12":"AAAA"}]}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"instances":[{"instance_id":"inst-a"},{"instance_id":"inst-a"}]}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"instances":[{"instance_id":"inst_a"}]}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"instances":[{"instance_id":"inst-a","auth_mode":"basic"}]}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"instances":[]}""").isFailure)
        assertTrue(ConfigJsonParser.parse("""{"admin_token":"x"}""").isFailure)

        val raw = """
            {
              "instances": [
                {"instance_id":"inst-a","server_origin":"https://[2001:db8::7]","mqtt_username":"ua","listen_ns":"public","listen_agent":"human-user","allowed_origins":["inst-b"]},
                {"instance_id":"inst-b","server_origin":"https://b.example:8443","mqtt_username":"ub","listen_ns":"org/proj","listen_agent":"seat-b","dual_subscribe_legacy_v1":false}
              ],
              "active_instance_id": "inst-b",
              "dual_subscribe_legacy_v1": true
            }
        """.trimIndent()
        assertTrue(ConfigJsonParser.parse(raw).isSuccess)
        val h = Harness()
        val imported = h.store.importJsonConfig(raw).getOrThrow()
        assertEquals(2, imported.instances.size)
        assertEquals("inst-b", imported.activeInstanceId)
        assertEquals(2, h.store.listInstanceConfigs().size)
        assertEquals("https://[2001:db8::7]", h.store.forInstance("inst-a").loadConfig().serverOrigin)
        assertFalse(h.store.forInstance("inst-b").loadConfig().dualSubscribeLegacyV1)

        val before = h.store.loadConfig()
        val badSecond = """{"instances":[{"instance_id":"inst-a","mqtt_username":"ok"},{"instance_id":"inst-b","listen_ns":"bad+ns"}]}"""
        assertTrue(h.store.importJsonConfig(badSecond).isFailure)
        assertEquals(before, h.store.loadConfig())
    }

    @Test
    fun instanceJsonCodecRoundTripAndCorruptRejected() {
        val profiles = listOf(
            InstanceConfig(instanceId = "inst-a", instanceLabel = "本地", serverOrigin = "https://a.example", mqttUsername = "u"),
            InstanceConfig(instanceId = "inst-b", serverOrigin = "https://b.example", authMode = "mtls", certAlias = Pkcs12Manager.aliasFor("inst-b"), allowedOrigins = listOf("inst-a")),
        )
        val encoded = InstanceJsonCodec.encodeProfiles(profiles)
        assertEquals(profiles, InstanceJsonCodec.decodeProfiles(encoded))
        assertFalse(encoded.contains("\"mqtt_password\""))
        assertFalse(encoded.contains("\"password\":"))
        assertTrue(runCatching { InstanceJsonCodec.decodeProfiles("{oops") }.isFailure)
        assertTrue(runCatching { InstanceJsonCodec.decodeProfiles("[{\"instance_id\":\"inst-a\",\"server_origin\":\"http://x\"}]") }.isFailure)
    }

    @Test
    fun connectionTesterPerInstanceInvalidOriginZeroesPasswordWithoutNetwork() {
        val h = Harness()
        h.store.saveMqttPasswordFor("inst-a", "stored-pw".toCharArray())
        val tester = dev.mqttagent.companion.mqtt.ConnectionTester(h.store)
        val override = "override-pw".toCharArray()
        val res = runBlocking {
            tester.testConnection(
                validConfig("inst-a", origin = "https://[::1-bad"),
                override,
            )
        }
        assertFalse(res.ok)
        assertEquals(TestConnCode.INVALID_CONFIG, res.code)
        assertTrue(override.all { it == '\u0000' })
        assertEquals("stored-pw", String(h.store.getMqttPasswordFor("inst-a")!!))

        val missingPw = runBlocking {
            tester.testConnection(validConfig("inst-b"), null)
        }
        assertEquals(TestConnCode.INVALID_CONFIG, missingPw.code)
        assertEquals("缺少 MQTT 密码", missingPw.detail)
    }

    @Test
    fun connectionTesterSourcePerInstanceProbeAndNoPublish() {
        val cwd = java.io.File(System.getProperty("user.dir") ?: ".")
        val src = listOf(cwd, cwd.parentFile, cwd.parentFile?.parentFile)
            .filterNotNull()
            .flatMap { listOf(java.io.File(it, "src/main/java/dev/mqttagent/companion/mqtt/ConnectionTester.kt"), java.io.File(it, "app/src/main/java/dev/mqttagent/companion/mqtt/ConnectionTester.kt")) }
            .first { it.isFile }.readText(Charsets.UTF_8)
        assertTrue(src.contains("configRepo.forInstance(instanceKey)"))
        assertTrue(src.contains("client.subscribe(topic, 1)"))
        assertFalse(src.contains(".publish("))
    }
    @Test
    fun singleInstanceJsonImportEncryptsPasswordWithTargetInstanceSlotAAD() {
        val h = Harness()
        h.store.saveConfig(validConfig("local", "https://local.example").copy(mqttUsername = "u-local"))
        h.store.saveMqttPassword("global-pw-secret".toCharArray())
        val jsonText = """
            {"instance_id":"inst-a","server_origin":"https://a.example","mqtt_username":"alice-a",
             "mqtt_password":"pw-for-inst-a","listen_ns":"public","listen_agent":"human-user"}
        """.trimIndent()
        val res = h.store.importJsonConfig(jsonText)
        assertTrue("导入应成功：${res.exceptionOrNull()}", res.isSuccess)
        val got = h.store.getMqttPasswordFor("inst-a")
        assertNotNull("目标 inst-a 槽口令必须可按本槽 AAD 解密（不得硬传空槽 AAD）", got)
        assertEquals("pw-for-inst-a", String(got!!))
        assertEquals("默认 local 槽原密码不得被覆盖", "global-pw-secret", String(h.store.getMqttPassword()!!))

        val reopened = ConfigStore(h.kv, h.files, h.crypto, Pkcs12Manager())
        assertEquals("pw-for-inst-a", String(reopened.getMqttPasswordFor("inst-a")!!))
    }

    @Test
    fun setActiveAndSaveInstanceEnsureClientIdsPerSlotNoGlobalFallback() {
        val h = Harness()
        h.store.saveConfig(validConfig("local", "https://local.example").copy(mqttUsername = "u-local"))
        val globalCid = h.store.ensureClientId()
        assertTrue(globalCid.startsWith("android-notify-"))
        h.store.saveInstanceConfig(InstanceConfig(instanceId = "inst-a", serverOrigin = "https://a.example", mqttUsername = "ua"))
        h.store.saveInstanceConfig(InstanceConfig(instanceId = "inst-b", serverOrigin = "https://b.example", mqttUsername = "ub"))

        val cidA = h.store.setActiveInstanceId("inst-a")!!.clientId
        assertTrue(cidA.startsWith("android-notify-"))
        assertTrue("非 local 槽不得回退全局 K_CLIENT_ID", cidA != globalCid)
        val cidB = h.store.setActiveInstanceId("inst-b")!!.clientId
        assertTrue(cidB.startsWith("android-notify-"))
        assertTrue("切实例 clientId 必须唯一", cidB != cidA)
        assertTrue(cidB != globalCid)

        h.store.setActiveInstanceId("inst-a")
        assertEquals(cidA, h.store.loadConfig().clientId)
        val reopened = ConfigStore(h.kv, h.files, KeystoreCrypto(FakeSecretKeyProvider()), Pkcs12Manager())
        assertEquals(cidA, reopened.forInstance("inst-a").loadConfig().clientId)
        assertEquals(cidB, reopened.forInstance("inst-b").loadConfig().clientId)
        assertNotEquals(reopened.forInstance("inst-a").ensureClientId(), reopened.forInstance("inst-b").ensureClientId())
    }

    @Test
    fun scopedSaveOnNonActiveInstanceDoesNotCorruptActiveOrClientIdSlots() {
        val h = Harness()
        h.store.saveInstanceConfig(InstanceConfig(instanceId = "inst-a", serverOrigin = "https://a.example", mqttUsername = "ua"))
        h.store.saveInstanceConfig(InstanceConfig(instanceId = "inst-b", serverOrigin = "https://b.example", mqttUsername = "ub"))
        h.store.setActiveInstanceId("inst-a")
        val cidA = h.store.loadConfig().clientId

        val repoB = h.store.forInstance("inst-b")
        repoB.saveConfig(validConfig("inst-a", "https://b-new.example").copy(mqttUsername = "ub", instanceId = "inst-a"))

        assertEquals("inst-a", h.store.getActiveInstanceId())
        assertEquals("https://b-new.example", h.store.forInstance("inst-b").loadConfig().serverOrigin)
        assertEquals("inst-b", h.store.forInstance("inst-b").loadConfig().instanceId)
        assertEquals(cidA, h.store.forInstance("inst-a").loadConfig().clientId)
        assertEquals(cidA, h.store.loadConfig().clientId)
    }

    @Test
    fun settingsFormActiveSlotEndToEndWithConnectionTesterPasswordLookup() {
        val h = Harness()
        h.store.saveInstanceConfig(InstanceConfig(instanceId = "inst-a", serverOrigin = "https://a.example", mqttUsername = "alice-a"))
        h.store.saveInstanceConfig(InstanceConfig(instanceId = "inst-b", serverOrigin = "https://127.0.0.1:9", mqttUsername = "alice-b"))
        h.store.setActiveInstanceId("inst-b")
        h.store.saveMqttPasswordFor("inst-a", "pw-a-only".toCharArray())

        val formStore = dev.mqttagent.companion.ui.SettingsInstanceFormStore(h.store)
        assertEquals("inst-b", formStore.activeInstanceId())
        val repo = formStore.activeScopedRepo()
        repo.saveMqttPassword("pw-b-only".toCharArray())
        repo.saveConfig(repo.loadConfig().copy(serverOrigin = "https://127.0.0.1:9", mqttUsername = "alice-b"))
        repo.ensureClientId()

        val loaded = formStore.loadFromActiveSlot()
        assertEquals("inst-b", loaded.instanceId)
        assertEquals("https://127.0.0.1:9", loaded.serverOrigin)
        assertTrue(formStore.hasPasswordInActiveSlot())
        assertEquals("pw-b-only", String(formStore.passwordForActiveTest()!!))
        assertNull("活动实例表单不得写全局默认口令槽", h.store.getMqttPassword())
        assertEquals("inst-a 槽口令不得被 inst-b 表单污染", "pw-a-only", String(h.store.getMqttPasswordFor("inst-a")!!))
        assertTrue(formStore.ensureClientIdForActive().startsWith("android-notify-"))

        h.store.setActiveInstanceId("inst-a")
        assertEquals("inst-a", formStore.activeInstanceId())
        assertEquals("pw-a-only", String(formStore.passwordForActiveTest()!!))
        h.store.setActiveInstanceId("inst-b")

        val tester = dev.mqttagent.companion.mqtt.ConnectionTester(h.store)
        h.store.clearMqttPasswordFor("inst-b")
        val missing = kotlinx.coroutines.runBlocking { tester.testConnection(loaded, null) }
        assertEquals(TestConnCode.INVALID_CONFIG, missing.code)
        assertEquals("缺少 MQTT 密码", missing.detail)

        h.store.saveMqttPasswordFor("inst-b", "pw-b-only".toCharArray())
        val withPw = kotlinx.coroutines.runBlocking { tester.testConnection(loaded, null) }
        assertTrue("inst-b 已配置口令时 ConnectionTester 必须取到该槽口令（不得报缺密码）", withPw.detail != "缺少 MQTT 密码")
    }
}

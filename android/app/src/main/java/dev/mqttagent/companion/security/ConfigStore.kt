package dev.mqttagent.companion.security

import android.content.Context
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.CertMetadata
import dev.mqttagent.companion.core.ClientCertMaterial
import dev.mqttagent.companion.core.ConfigRepository
import dev.mqttagent.companion.core.InstanceConfig
import org.json.JSONObject
import java.io.File
import java.util.Base64
import java.util.UUID

/**
 * Encrypted multi-instance configuration and certificate store (IN-13 第 4/7/10 项)。
 * - 口令、p12（含口令）、自定义 CA 均 AES-256-GCM 加密且 AAD 绑定实例槽位，跨实例搬移密文必解密失败；
 * - v1→v2 首次读取自动迁移：`config_schema_version=2`、`dualSubscribeLegacyV1=true`、一次性不覆盖备份、
 *   保留原加密口令键与原 mTLS 证书文件不丢；声明 v2 但损坏/未知版本一律 fail-closed 拒绝回退 v1。
 */
class ConfigStore internal constructor(
    private val kv: KeyValueStore,
    private val files: FileStore,
    private val crypto: KeystoreCrypto,
    private val pkcs12: Pkcs12Manager = Pkcs12Manager(),
) : ConfigRepository {
    constructor(context: Context) : this(
        SharedPrefsStore(context.applicationContext),
        AndroidFileStore(File(context.applicationContext.filesDir, "secure")),
        KeystoreCrypto(),
    )

    private val lock = Any()

    override fun loadConfig(): AppConfig = synchronized(lock) { loadConfigLocked() }

    override fun saveConfig(config: AppConfig): AppConfig = synchronized(lock) {
        persistSingleLocked(config, importedPasswordBlob = null)
    }

    override fun getMqttPassword(): CharArray? = synchronized(lock) {
        val encoded = kv.getString(K_PASSWORD_ENC) ?: return null
        try {
            bytesToChars(crypto.decrypt(Base64.getDecoder().decode(encoded), AAD_PASSWORD))
        } catch (_: Throwable) {
            null
        }
    }

    override fun saveMqttPassword(password: CharArray) = synchronized(lock) {
        savePasswordForSlotLocked(slotFor(""), password)
    }

    override fun clearMqttPassword() = synchronized(lock) {
        kv.edit { it.remove(K_PASSWORD_ENC) }
        Unit
    }

    override fun hasMqttPassword(): Boolean = synchronized(lock) {
        kv.getString(K_PASSWORD_ENC) != null
    }

    override fun ensureClientId(): String = synchronized(lock) {
        ensureClientIdForSlotLocked("")
    }

    override fun importJsonConfig(rawJson: String): Result<AppConfig> = synchronized(lock) {
        val parsed = ConfigJsonParser.parse(rawJson)
        try {
            parsed.mapCatching { imported ->
                val base = loadConfigLocked()
                if (imported.instances != null) {
                    persistMultiImportLocked(base, imported)
                } else {
                    val mergedOrigin = ConfigValidation.origin(
                        imported.serverOrigin ?: base.serverOrigin,
                    ).getOrThrow()
                    val merged = base.copy(
                        serverOrigin = mergedOrigin,
                        webuiBasePath = imported.webuiBasePath?.let {
                            AppConfig.normalizeWebPath(it, true)
                        } ?: base.webuiBasePath,
                        mqttWsPath = imported.mqttWsPath?.let {
                            AppConfig.normalizeWebPath(it, false)
                        } ?: base.mqttWsPath,
                        mqttUsername = ConfigValidation.username(
                            (imported.mqttUsername ?: base.mqttUsername).trim(),
                        ).getOrThrow(),
                        listenNamespace = ConfigValidation.namespace(
                            imported.listenNamespace ?: base.listenNamespace,
                        ).getOrThrow(),
                        listenAgentId = ConfigValidation.agentId(
                            imported.listenAgentId ?: base.listenAgentId,
                        ).getOrThrow(),
                        watchGroups = imported.watchGroups ?: base.watchGroups,
                        watchMentionAll = imported.watchMentionAll ?: base.watchMentionAll,
                        instanceId = imported.instanceId ?: base.instanceId,
                        activeInstanceId = imported.activeInstanceId ?: base.activeInstanceId,
                        allowedOrigins = imported.allowedOrigins ?: base.allowedOrigins,
                        dualSubscribeLegacyV1 = imported.dualSubscribeLegacyV1
                            ?: base.dualSubscribeLegacyV1,
                        authMode = imported.authMode ?: base.authMode,
                        clientId = base.clientId,
                        configRevision = base.configRevision,
                        configSchemaVersion = 2,
                    )
                    persistSingleLocked(merged, passwordBlobOf(imported.password, merged.instanceId))
                }
            }
        } finally {
            parsed.getOrNull()?.let { clearImportedSecrets(it) }
        }
    }

    override fun loadClientCertMaterial(): ClientCertMaterial? = synchronized(lock) {
        readCertMaterialLocked(certFileForSlot(""), aadFor(AAD_P12, ""))
    }

    override fun loadCertMetadata(): CertMetadata? = synchronized(lock) {
        loadCertMetadataForSlotLocked("")
    }

    override fun importPkcs12(p12Bytes: ByteArray, password: CharArray): Result<CertMetadata> =
        importPkcs12For("", p12Bytes, password)

    override fun clearClientCert() = synchronized(lock) {
        files.delete(FILE_P12)
        check(files.read(FILE_P12) == null) { "证书文件删除失败" }
    }

    override fun loadCustomCaPem(): String? = synchronized(lock) {
        loadCaForSlotLocked("")
    }

    override fun saveCustomCaPem(pem: String): Result<Unit> = saveCustomCaPemFor("", pem)

    override fun clearCustomCaPem() = synchronized(lock) {
        kv.edit { it.remove(K_CA_ENC) }
        Unit
    }

    override fun validateNamespace(ns: String): Result<String> = ConfigValidation.namespace(ns)
    override fun validateAgentId(id: String): Result<String> = ConfigValidation.agentId(id)
    override fun normalizeOrigin(raw: String): Result<String> = ConfigValidation.origin(raw)

    // ─────────────────────────── 多实例接口实现 ───────────────────────────

    override fun forInstance(instanceId: String): ConfigRepository =
        ScopedConfigRepository(instanceId.ifBlank { "local" })

    override fun getActiveInstanceId(): String = synchronized(lock) {
        loadConfigLocked().let { it.activeInstanceId.ifBlank { it.instanceId } }
    }

    override fun setActiveInstanceId(instanceId: String): AppConfig? = synchronized(lock) {
        val cur = loadConfigLocked()
        val profile = cur.instances.firstOrNull { it.instanceId == instanceId }
            ?: if (cur.instanceId == instanceId || (cur.instances.isEmpty() && instanceId == "local")) {
                cur.toInstanceConfig().copy(instanceId = instanceId)
            } else {
                return null
            }
        val updated = profile.toAppConfig(cur).copy(
            instanceId = profile.instanceId,
            activeInstanceId = profile.instanceId,
            instances = cur.instances.ifEmpty { listOf(profile) },
            clientId = ensureClientIdForSlotLocked(slotFor(profile.instanceId)),
            configRevision = maxOf(cur.configRevision, kv.getLong(K_REVISION, 0L)) + 1L,
            dualSubscribeLegacyV1 = profile.dualSubscribeLegacyV1,
            configSchemaVersion = 2,
        )
        check(kv.edit { editor -> writeAllConfig(editor, updated, emptyMap()) }) { "切换实例写入失败" }
        AppStateBus.updateConfigRevision(updated.configRevision)
        updated
    }

    override fun listInstanceConfigs(): List<InstanceConfig> = synchronized(lock) {
        loadConfigLocked().instances.ifEmpty { listOf(loadConfigLocked().toInstanceConfig()) }
    }

    override fun saveInstanceConfig(profile: InstanceConfig): Result<AppConfig> = synchronized(lock) {
        runCatching {
            ConfigValidation.instanceId(profile.instanceId).getOrThrow()
            val cleanOrigin = ConfigValidation.origin(profile.serverOrigin).getOrThrow()
            val cleanNs = ConfigValidation.namespace(profile.listenNamespace).getOrThrow()
            val cleanSeat = ConfigValidation.agentId(profile.listenAgentId).getOrThrow()
            if (profile.mqttUsername.isNotBlank()) {
                ConfigValidation.username(profile.mqttUsername).getOrThrow()
            }
            ConfigValidation.authMode(profile.authMode).getOrThrow()
            profile.allowedOrigins.forEach { ConfigValidation.instanceId(it).getOrThrow() }
            val clean = profile.copy(
                serverOrigin = cleanOrigin,
                webuiBasePath = AppConfig.normalizeWebPath(profile.webuiBasePath, true),
                mqttWsPath = AppConfig.normalizeWebPath(profile.mqttWsPath, false),
                listenNamespace = cleanNs,
                listenAgentId = cleanSeat,
                authMode = ConfigValidation.authMode(profile.authMode).getOrThrow(),
            )
            val cur = loadConfigLocked()
            val profiles = upsertProfile(cur.instances, clean)
            val activeId = cur.activeInstanceId.takeIf { id -> profiles.any { it.instanceId == id } }
                ?: clean.instanceId
            val activeProfile = profiles.first { it.instanceId == activeId }
            val updated = activeProfile.toAppConfig(cur).copy(
                instanceId = activeProfile.instanceId,
                activeInstanceId = activeId,
                instances = profiles,
                clientId = ensureClientIdForSlotLocked(slotFor(activeProfile.instanceId)),
                configRevision = maxOf(cur.configRevision, kv.getLong(K_REVISION, 0L)) + 1L,
                configSchemaVersion = 2,
            )
            check(kv.edit { editor -> writeAllConfig(editor, updated, emptyMap()) }) { "实例写入失败" }
            AppStateBus.updateConfigRevision(updated.configRevision)
            updated
        }
    }

    override fun getMqttPasswordFor(instanceId: String): CharArray? = synchronized(lock) {
        val slot = slotFor(instanceId)
        if (slot.isEmpty()) return getMqttPassword()
        val encoded = kv.getString(passwordKeyForSlot(slot)) ?: return null
        try {
            bytesToChars(crypto.decrypt(Base64.getDecoder().decode(encoded), aadFor(AAD_PASSWORD, slot)))
        } catch (_: Throwable) {
            null
        }
    }

    override fun saveMqttPasswordFor(instanceId: String, password: CharArray) = synchronized(lock) {
        savePasswordForSlotLocked(slotFor(instanceId), password)
    }

    override fun clearMqttPasswordFor(instanceId: String) = synchronized(lock) {
        val slot = slotFor(instanceId)
        kv.edit { it.remove(passwordKeyForSlot(slot)) }
        Unit
    }

    override fun hasMqttPasswordFor(instanceId: String): Boolean = synchronized(lock) {
        kv.getString(passwordKeyForSlot(slotFor(instanceId))) != null
    }

    override fun loadClientCertMaterialFor(instanceId: String): ClientCertMaterial? = synchronized(lock) {
        val slot = slotFor(instanceId)
        readCertMaterialLocked(certFileForSlot(slot), aadFor(AAD_P12, slot))
    }

    override fun loadCertMetadataFor(instanceId: String): CertMetadata? = synchronized(lock) {
        loadCertMetadataForSlotLocked(slotFor(instanceId))
    }

    override fun importPkcs12For(
        instanceId: String,
        p12Bytes: ByteArray,
        password: CharArray,
    ): Result<CertMetadata> = synchronized(lock) {
        val slot = slotFor(instanceId)
        if (slot.isNotEmpty()) {
            runCatching { ConfigValidation.instanceId(slot).getOrThrow() }
                .onFailure {
                    password.fill('\u0000')
                    return Result.failure(IllegalArgumentException("非法实例 slot"))
                }
        }
        if (p12Bytes.size > Pkcs12Manager.MAX_BYTES) {
            password.fill('\u0000')
            return Result.failure(IllegalArgumentException("证书文件超过 1 MiB"))
        }
        val forStorage = password.copyOf()
        try {
            pkcs12.parseForInstance(instanceId.ifBlank { "local" }, p12Bytes, password).mapCatching { material ->
                val passwordBytes = charsToBytes(forStorage)
                try {
                    val blob = JSONObject()
                        .put("p12", CertJsonCodec.base64(p12Bytes))
                        .put("password", CertJsonCodec.base64(passwordBytes))
                        .put("metadata", JSONObject(CertJsonCodec.encodeMetadata(material.metadata)))
                    val encrypted = crypto.encrypt(
                        blob.toString().toByteArray(Charsets.UTF_8),
                        aadFor(AAD_P12, slot),
                    )
                    val fileName = certFileForSlot(slot)
                    val previous = files.read(fileName)
                    try {
                        files.writeAtomic(fileName, encrypted)
                    } catch (t: Exception) {
                        if (previous != null) {
                            runCatching { files.writeAtomic(fileName, previous) }
                        } else {
                            runCatching { files.delete(fileName) }
                        }
                        throw t
                    }
                    material.metadata
                } finally {
                    passwordBytes.fill(0)
                }
            }
        } finally {
            forStorage.fill('\u0000')
        }
    }

    override fun clearClientCertFor(instanceId: String) = synchronized(lock) {
        val slot = slotFor(instanceId)
        if (slot.isEmpty()) {
            clearClientCert()
        } else {
            val name = certFileForSlot(slot)
            files.delete(name)
            check(files.read(name) == null) { "实例证书删除失败" }
        }
    }

    override fun loadCustomCaPemFor(instanceId: String): String? = synchronized(lock) {
        loadCaForSlotLocked(slotFor(instanceId))
    }

    override fun saveCustomCaPemFor(instanceId: String, pem: String): Result<Unit> = synchronized(lock) {
        runCatching {
            val slot = slotFor(instanceId)
            TlsFactory.parsePem(pem)
            val encrypted = crypto.encrypt(pem.toByteArray(Charsets.UTF_8), aadFor(AAD_CA, slot))
            check(kv.edit { it.putString(caKeyForSlot(slot), CertJsonCodec.base64(encrypted)) }) { "CA 写入失败" }
        }
    }

    override fun clearCustomCaPemFor(instanceId: String) = synchronized(lock) {
        val key = caKeyForSlot(slotFor(instanceId))
        kv.edit { it.remove(key) }
        Unit
    }

    // ─────────────────────────── 内部实现 ───────────────────────────

    private fun loadConfigLocked(): AppConfig {
        val schema = kv.getLong(K_SCHEMA_VERSION, 0L)
        if (schema != 0L && schema != 1L && schema != 2L) {
            throw IllegalStateException("不支持的 config_schema_version：$schema")
        }
        val dualV1 = kv.getBoolean(K_DUAL_SUB_V1, true)
        val activeIdRaw = kv.getString(K_ACTIVE_INSTANCE) ?: ""
        if (schema < 2L) {
            val legacyFlat = readFlatFieldsLocked(
                instanceId = "local",
                activeInstanceId = "",
                instances = emptyList(),
                dualV1 = kv.getBoolean(K_DUAL_SUB_V1, true),
                clientId = kv.getString(K_CLIENT_ID) ?: "",
            )
            val profiles = if (legacyFlat.serverOrigin.isNotBlank()) listOf(legacyFlat.toInstanceConfig()) else emptyList()
            val migrated = legacyFlat.copy(
                instances = profiles,
                activeInstanceId = "",
                configSchemaVersion = 2,
            )
            val backupSnapshot = InstanceJsonCodec.encodeProfiles(listOf(legacyFlat.toInstanceConfig()))
            val hasBackup = kv.getString(K_V1_BACKUP_JSON) != null
            check(
                kv.edit { editor ->
                    writeAllConfig(editor, migrated, emptyMap())
                    if (!hasBackup) editor.putString(K_V1_BACKUP_JSON, backupSnapshot)
                },
            ) { "v1→v2 配置迁移落盘失败" }
            return migrated
        }
        val rawInstances = kv.getString(K_INSTANCES_JSON)
        val instances = if (rawInstances.isNullOrBlank()) {
            emptyList()
        } else {
            try {
                InstanceJsonCodec.decodeProfiles(rawInstances)
            } catch (t: Throwable) {
                throw IllegalStateException("v2 instances_json 损坏，拒绝回退 v1", t)
            }
        }
        val resolvedActive = activeIdRaw.ifBlank { instances.firstOrNull()?.instanceId.orEmpty() }
        val activeProfile = instances.firstOrNull { it.instanceId == resolvedActive }
            ?: instances.firstOrNull()
        val effectiveInstanceId = activeProfile?.instanceId ?: "local"
        val slot = slotFor(effectiveInstanceId)
        var flat = readFlatFieldsLocked(
            instanceId = effectiveInstanceId,
            activeInstanceId = activeIdRaw,
            instances = instances,
            dualV1 = dualV1,
            clientId = clientIdRawForSlotLocked(slot),
        )
        if (activeProfile != null) {
            flat = overlayProfile(flat, activeProfile)
        }
        return flat.copy(configSchemaVersion = 2, dualSubscribeLegacyV1 = flat.dualSubscribeLegacyV1)
    }

    private fun readFlatFieldsLocked(
        instanceId: String,
        activeInstanceId: String,
        instances: List<InstanceConfig>,
        dualV1: Boolean,
        clientId: String,
    ): AppConfig = AppConfig(
        serverOrigin = kv.getString(K_ORIGIN) ?: "",
        webuiBasePath = kv.getString(K_WEBUI) ?: AppConfig.DEFAULT_WEBUI_BASE_PATH,
        mqttWsPath = kv.getString(K_WS) ?: AppConfig.DEFAULT_MQTT_WS_PATH,
        mqttUsername = kv.getString(K_USER) ?: "",
        listenNamespace = kv.getString(K_NS) ?: AppConfig.DEFAULT_LISTEN_NAMESPACE,
        listenAgentId = kv.getString(K_AGENT) ?: AppConfig.DEFAULT_LISTEN_AGENT_ID,
        watchGroups = kv.getBoolean(K_WATCH_GROUPS, true),
        watchMentionAll = kv.getBoolean(K_WATCH_ALL, true),
        autoStartOnBoot = kv.getBoolean(K_AUTO_BOOT, true),
        excludeFromRecents = kv.getBoolean(K_EXCLUDE, false),
        serviceEnabled = kv.getBoolean(K_SERVICE, true),
        clientId = clientId,
        configRevision = kv.getLong(K_REVISION, 0L),
        instanceId = instanceId,
        activeInstanceId = activeInstanceId,
        instances = instances,
        allowedOrigins = decodeAllowedOriginsLocked(),
        dualSubscribeLegacyV1 = dualV1,
        configSchemaVersion = 2,
    )

    private fun decodeAllowedOriginsLocked(): List<String> {
        val raw = kv.getString(K_ALLOWED_ORIGINS) ?: return emptyList()
        return try {
            val arr = org.json.JSONArray(raw)
            (0 until arr.length()).map { arr.getString(it) }
        } catch (_: Throwable) {
            emptyList()
        }
    }

    private fun overlayProfile(base: AppConfig, profile: InstanceConfig): AppConfig = base.copy(
        serverOrigin = profile.serverOrigin,
        webuiBasePath = profile.webuiBasePath,
        mqttWsPath = profile.mqttWsPath,
        mqttUsername = profile.mqttUsername,
        listenNamespace = profile.listenNamespace,
        listenAgentId = profile.listenAgentId,
        watchGroups = profile.watchGroups,
        watchMentionAll = profile.watchMentionAll,
        authMode = profile.authMode,
        instanceId = profile.instanceId,
        instanceLabel = profile.instanceLabel,
        allowedOrigins = profile.allowedOrigins,
        dualSubscribeLegacyV1 = profile.dualSubscribeLegacyV1,
    )

    private fun persistSingleLocked(
        config: AppConfig,
        importedPasswordBlob: ByteArray?,
    ): AppConfig {
        val instanceId = config.instanceId.ifBlank { "local" }
        val slot = slotFor(instanceId)
        val clean = config.copy(
            serverOrigin = ConfigValidation.origin(config.serverOrigin).getOrThrow(),
            webuiBasePath = AppConfig.normalizeWebPath(config.webuiBasePath, true),
            mqttWsPath = AppConfig.normalizeWebPath(config.mqttWsPath, false),
            mqttUsername = ConfigValidation.username(config.mqttUsername).getOrThrow(),
            listenNamespace = ConfigValidation.namespace(config.listenNamespace).getOrThrow(),
            listenAgentId = ConfigValidation.agentId(config.listenAgentId).getOrThrow(),
            instanceId = instanceId,
            clientId = ensureClientIdForSlotLocked(slot),
            configRevision = maxOf(config.configRevision, kv.getLong(K_REVISION, 0L)) + 1L,
            configSchemaVersion = 2,
        )
        val profile = clean.toInstanceConfig()
        val existingInstances = loadConfigLocked().instances
        val mergedInstances = config.instances.fold(existingInstances) { acc, item -> upsertProfile(acc, item) }
        val profiles = upsertProfile(mergedInstances, profile)
        val storedActive = kv.getString(K_ACTIVE_INSTANCE).orEmpty()
        val activeId = clean.activeInstanceId.takeIf { id -> id.isNotBlank() && profiles.any { it.instanceId == id } }
            ?: storedActive.takeIf { id -> id.isNotBlank() && profiles.any { it.instanceId == id } }
            ?: instanceId
        val activeProfile = profiles.first { it.instanceId == activeId }
        val final = overlayProfile(clean, activeProfile).copy(
            instanceId = activeProfile.instanceId,
            activeInstanceId = activeId,
            instances = profiles,
            clientId = ensureClientIdForSlotLocked(slotFor(activeProfile.instanceId)),
            configRevision = clean.configRevision,
            dualSubscribeLegacyV1 = clean.dualSubscribeLegacyV1,
        )
        val passwordBlobs = mutableMapOf<String, ByteArray>()
        importedPasswordBlob?.let { passwordBlobs[passwordKeyForSlot(slot)] = it }
        check(kv.edit { editor -> writeAllConfig(editor, final, passwordBlobs) }) { "配置写入失败" }
        AppStateBus.updateConfigRevision(final.configRevision)
        return final
    }

    private fun persistMultiImportLocked(base: AppConfig, imported: ImportedConfig): AppConfig {
        val existingById = base.instances.associateBy { it.instanceId }
        val mergedProfiles = imported.instances.orEmpty().map { item ->
            val prev = existingById[item.instanceId]
            InstanceConfig(
                instanceId = item.instanceId,
                instanceLabel = item.instanceLabel ?: prev?.instanceLabel.orEmpty(),
                serverOrigin = ConfigValidation.origin(
                    item.serverOrigin ?: prev?.serverOrigin ?: base.serverOrigin,
                ).getOrThrow(),
                webuiBasePath = AppConfig.normalizeWebPath(
                    item.webuiBasePath ?: prev?.webuiBasePath ?: base.webuiBasePath,
                    true,
                ),
                mqttWsPath = AppConfig.normalizeWebPath(
                    item.mqttWsPath ?: prev?.mqttWsPath ?: base.mqttWsPath,
                    false,
                ),
                mqttUsername = ConfigValidation.username(
                    (item.mqttUsername ?: prev?.mqttUsername ?: base.mqttUsername).trim(),
                ).getOrThrow(),
                listenNamespace = ConfigValidation.namespace(
                    item.listenNamespace ?: prev?.listenNamespace ?: base.listenNamespace,
                ).getOrThrow(),
                listenAgentId = ConfigValidation.agentId(
                    item.listenAgentId ?: prev?.listenAgentId ?: base.listenAgentId,
                ).getOrThrow(),
                watchGroups = item.watchGroups ?: prev?.watchGroups ?: base.watchGroups,
                watchMentionAll = item.watchMentionAll ?: prev?.watchMentionAll ?: base.watchMentionAll,
                authMode = ConfigValidation.authMode(item.authMode ?: prev?.authMode ?: "password").getOrThrow(),
                allowedOrigins = item.allowedOrigins ?: prev?.allowedOrigins.orEmpty(),
                dualSubscribeLegacyV1 = item.dualSubscribeLegacyV1
                    ?: prev?.dualSubscribeLegacyV1
                    ?: imported.dualSubscribeLegacyV1
                    ?: true,
            )
        }
        val activeId = (imported.activeInstanceId ?: base.activeInstanceId)
            .takeIf { id -> mergedProfiles.any { it.instanceId == id } }
            ?: mergedProfiles.first().instanceId
        val activeProfile = mergedProfiles.first { it.instanceId == activeId }
        val passwordBlobs = mutableMapOf<String, ByteArray>()
        for (item in imported.instances.orEmpty()) {
            val pwd = item.password ?: continue
            passwordBlobs[passwordKeyForSlot(slotFor(item.instanceId))] =
                encryptPassword(pwd, slotFor(item.instanceId))
        }
        imported.password?.let { pwd ->
            passwordBlobs[passwordKeyForSlot(slotFor(activeProfile.instanceId))] =
                encryptPassword(pwd, slotFor(activeProfile.instanceId))
        }
        val baseFields = base.copy(
            autoStartOnBoot = base.autoStartOnBoot,
            dualSubscribeLegacyV1 = imported.dualSubscribeLegacyV1
                ?: activeProfile.dualSubscribeLegacyV1,
        )
        val merged = overlayProfile(baseFields, activeProfile).copy(
            instances = mergedProfiles,
            activeInstanceId = activeId,
            clientId = clientIdRawForSlotLocked(slotFor(activeProfile.instanceId))
                .ifBlank { ensureClientIdForSlotLocked(slotFor(activeProfile.instanceId)) },
            configRevision = maxOf(base.configRevision, kv.getLong(K_REVISION, 0L)) + 1L,
            configSchemaVersion = 2,
        )
        check(kv.edit { editor -> writeAllConfig(editor, merged, passwordBlobs) }) { "多实例导入写入失败" }
        AppStateBus.updateConfigRevision(merged.configRevision)
        return merged
    }

    private fun writeAllConfig(
        editor: KeyValueEditor,
        config: AppConfig,
        passwordBlobs: Map<String, ByteArray>,
    ) {
        writeConfig(editor, config)
        editor.putLong(K_SCHEMA_VERSION, 2L)
        editor.putBoolean(K_DUAL_SUB_V1, config.dualSubscribeLegacyV1)
        editor.putString(K_ACTIVE_INSTANCE, config.activeInstanceId)
        if (config.instances.isNotEmpty()) {
            editor.putString(K_INSTANCES_JSON, InstanceJsonCodec.encodeProfiles(config.instances))
        }
        val originsArr = org.json.JSONArray()
        config.allowedOrigins.forEach { originsArr.put(it) }
        editor.putString(K_ALLOWED_ORIGINS, originsArr.toString())
        for ((key, blob) in passwordBlobs) {
            editor.putString(key, CertJsonCodec.base64(blob))
        }
    }

    private fun writeConfig(editor: KeyValueEditor, config: AppConfig) {
        editor.putString(K_ORIGIN, config.serverOrigin)
        editor.putString(K_WEBUI, config.webuiBasePath)
        editor.putString(K_WS, config.mqttWsPath)
        editor.putString(K_USER, config.mqttUsername)
        editor.putString(K_NS, config.listenNamespace)
        editor.putString(K_AGENT, config.listenAgentId)
        editor.putBoolean(K_WATCH_GROUPS, config.watchGroups)
        editor.putBoolean(K_WATCH_ALL, config.watchMentionAll)
        editor.putBoolean(K_AUTO_BOOT, config.autoStartOnBoot)
        editor.putBoolean(K_EXCLUDE, config.excludeFromRecents)
        editor.putBoolean(K_SERVICE, config.serviceEnabled)
        editor.putString(clientIdKeyForSlot(slotFor(config.instanceId)), config.clientId)
        editor.putLong(K_REVISION, config.configRevision)
    }

    private fun passwordBlobOf(password: CharArray?, instanceId: String): ByteArray? {
        if (password == null) return null
        return encryptPassword(password, slotFor(instanceId))
    }

    private fun encryptPassword(password: CharArray, slot: String): ByteArray {
        val bytes = charsToBytes(password)
        return try {
            crypto.encrypt(bytes, aadFor(AAD_PASSWORD, slot))
        } finally {
            bytes.fill(0)
        }
    }

    private fun savePasswordForSlotLocked(slot: String, password: CharArray) {
        val encrypted = try {
            encryptPassword(password, slot)
        } finally {
            password.fill('\u0000')
        }
        check(kv.edit { it.putString(passwordKeyForSlot(slot), CertJsonCodec.base64(encrypted)) }) { "密码写入失败" }
    }

    private fun loadCaForSlotLocked(slot: String): String? {
        val encoded = kv.getString(caKeyForSlot(slot)) ?: return null
        return try {
            crypto.decryptString(Base64.getDecoder().decode(encoded), aadFor(AAD_CA, slot))
        } catch (_: Throwable) {
            null
        }
    }

    private fun readCertMaterialLocked(fileName: String, aad: ByteArray): ClientCertMaterial? {
        val encrypted = files.read(fileName) ?: return null
        return try {
            val blob = JSONObject(String(crypto.decrypt(encrypted, aad), Charsets.UTF_8))
            val p12 = Base64.getDecoder().decode(blob.getString("p12"))
            val password = bytesToChars(Base64.getDecoder().decode(blob.getString("password")))
            pkcs12.parse(p12, password).getOrNull()
        } catch (_: Throwable) {
            null
        }
    }

    private fun loadCertMetadataForSlotLocked(slot: String): CertMetadata? {
        val encrypted = files.read(certFileForSlot(slot)) ?: return null
        return try {
            val blob = JSONObject(String(crypto.decrypt(encrypted, aadFor(AAD_P12, slot)), Charsets.UTF_8))
            CertJsonCodec.decodeMetadata(blob.getJSONObject("metadata").toString())
        } catch (_: Throwable) {
            null
        }
    }

    private fun ensureClientIdForSlotLocked(slot: String): String {
        val existing = clientIdRawForSlotLocked(slot)
        if (existing.isNotEmpty() && CLIENT_ID.matches(existing)) return existing
        val generated = "android-notify-" + UUID.randomUUID().toString()
            .replace("-", "").take(8)
        check(kv.edit { it.putString(clientIdKeyForSlot(slot), generated) }) { "clientId 写入失败" }
        return generated
    }

    private fun clientIdRawForSlotLocked(slot: String): String =
        kv.getString(clientIdKeyForSlot(slot)).orEmpty()

    private fun clearImportedSecrets(imported: ImportedConfig) {
        imported.password?.fill('\u0000')
        imported.instances?.forEach { it.password?.fill('\u0000') }
    }

    private inner class ScopedConfigRepository(private val scopeInstance: String) : ConfigRepository {
        override fun loadConfig(): AppConfig = synchronized(lock) {
            val full = loadConfigLocked()
            val profile = full.profileFor(scopeInstance)
            overlayProfile(full, profile).copy(
                instanceId = profile.instanceId,
                clientId = clientIdRawForSlotLocked(slotFor(profile.instanceId)),
            )
        }
        override fun saveConfig(config: AppConfig): AppConfig =
            this@ConfigStore.saveConfig(config.copy(instanceId = scopeInstance))
        override fun getMqttPassword(): CharArray? = this@ConfigStore.getMqttPasswordFor(scopeInstance)
        override fun saveMqttPassword(password: CharArray) = this@ConfigStore.saveMqttPasswordFor(scopeInstance, password)
        override fun clearMqttPassword() = this@ConfigStore.clearMqttPasswordFor(scopeInstance)
        override fun hasMqttPassword(): Boolean = this@ConfigStore.hasMqttPasswordFor(scopeInstance)
        override fun ensureClientId(): String = synchronized(lock) {
            ensureClientIdForSlotLocked(slotFor(scopeInstance))
        }
        override fun importJsonConfig(rawJson: String): Result<AppConfig> = this@ConfigStore.importJsonConfig(rawJson)
        override fun loadClientCertMaterial(): ClientCertMaterial? = this@ConfigStore.loadClientCertMaterialFor(scopeInstance)
        override fun loadCertMetadata(): CertMetadata? = this@ConfigStore.loadCertMetadataFor(scopeInstance)
        override fun importPkcs12(p12Bytes: ByteArray, password: CharArray): Result<CertMetadata> =
            this@ConfigStore.importPkcs12For(scopeInstance, p12Bytes, password)
        override fun clearClientCert() = this@ConfigStore.clearClientCertFor(scopeInstance)
        override fun loadCustomCaPem(): String? = this@ConfigStore.loadCustomCaPemFor(scopeInstance)
        override fun saveCustomCaPem(pem: String): Result<Unit> = this@ConfigStore.saveCustomCaPemFor(scopeInstance, pem)
        override fun clearCustomCaPem() = this@ConfigStore.clearCustomCaPemFor(scopeInstance)
        override fun validateNamespace(ns: String): Result<String> = ConfigValidation.namespace(ns)
        override fun validateAgentId(id: String): Result<String> = ConfigValidation.agentId(id)
        override fun normalizeOrigin(raw: String): Result<String> = ConfigValidation.origin(raw)
        override fun getMqttPasswordFor(instanceId: String): CharArray? = this@ConfigStore.getMqttPasswordFor(instanceId)
        override fun saveMqttPasswordFor(instanceId: String, password: CharArray) = this@ConfigStore.saveMqttPasswordFor(instanceId, password)
        override fun clearMqttPasswordFor(instanceId: String) = this@ConfigStore.clearMqttPasswordFor(instanceId)
        override fun hasMqttPasswordFor(instanceId: String): Boolean = this@ConfigStore.hasMqttPasswordFor(instanceId)
        override fun loadClientCertMaterialFor(instanceId: String): ClientCertMaterial? = this@ConfigStore.loadClientCertMaterialFor(instanceId)
        override fun loadCertMetadataFor(instanceId: String): CertMetadata? = this@ConfigStore.loadCertMetadataFor(instanceId)
        override fun importPkcs12For(instanceId: String, p12Bytes: ByteArray, password: CharArray): Result<CertMetadata> = this@ConfigStore.importPkcs12For(instanceId, p12Bytes, password)
        override fun clearClientCertFor(instanceId: String) = this@ConfigStore.clearClientCertFor(instanceId)
        override fun loadCustomCaPemFor(instanceId: String): String? = this@ConfigStore.loadCustomCaPemFor(instanceId)
        override fun saveCustomCaPemFor(instanceId: String, pem: String): Result<Unit> = this@ConfigStore.saveCustomCaPemFor(instanceId, pem)
        override fun clearCustomCaPemFor(instanceId: String) = this@ConfigStore.clearCustomCaPemFor(instanceId)
        override fun forInstance(instanceId: String): ConfigRepository =
            this@ConfigStore.forInstance(instanceId)
        override fun getActiveInstanceId(): String = this@ConfigStore.getActiveInstanceId()
        override fun setActiveInstanceId(instanceId: String): AppConfig? =
            this@ConfigStore.setActiveInstanceId(instanceId)
        override fun listInstanceConfigs(): List<InstanceConfig> = this@ConfigStore.listInstanceConfigs()
        override fun saveInstanceConfig(profile: InstanceConfig): Result<AppConfig> =
            this@ConfigStore.saveInstanceConfig(profile)
    }

    companion object {
        private const val K_ORIGIN = "server_origin"
        private const val K_WEBUI = "webui_base_path"
        private const val K_WS = "mqtt_ws_path"
        private const val K_USER = "mqtt_username"
        private const val K_NS = "listen_ns"
        private const val K_AGENT = "listen_agent"
        private const val K_WATCH_GROUPS = "watch_groups"
        private const val K_WATCH_ALL = "watch_mention_all"
        private const val K_AUTO_BOOT = "auto_start_on_boot"
        private const val K_EXCLUDE = "exclude_from_recents"
        private const val K_SERVICE = "service_enabled"
        private const val K_CLIENT_ID = "client_id"
        private const val K_REVISION = "config_revision"
        private const val K_PASSWORD_ENC = "mqtt_password_enc"
        private const val K_CA_ENC = "custom_ca_enc"
        private const val FILE_P12 = "client_cert.bin"
        private const val K_SCHEMA_VERSION = "config_schema_version"
        private const val K_DUAL_SUB_V1 = "dual_subscribe_legacy_v1"
        private const val K_INSTANCES_JSON = "instances_json"
        private const val K_ACTIVE_INSTANCE = "active_instance_id"
        private const val K_ALLOWED_ORIGINS = "allowed_origins"
        private const val K_V1_BACKUP_JSON = "config_v1_backup_json"
        private val CLIENT_ID = Regex("^android-notify-[0-9a-f]{8}$")
        private val AAD_PASSWORD = "mqttagent.companion:v1:mqtt_password".toByteArray()
        private val AAD_P12 = "mqttagent.companion:v1:p12".toByteArray()
        private val AAD_CA = "mqttagent.companion:v1:ca".toByteArray()

        internal fun slotFor(instanceId: String): String =
            if (instanceId.isBlank() || instanceId == "local") "" else instanceId

        internal fun passwordKeyForSlot(slot: String): String =
            if (slot.isEmpty()) K_PASSWORD_ENC else "${K_PASSWORD_ENC}_$slot"

        internal fun certFileForSlot(slot: String): String =
            if (slot.isEmpty()) FILE_P12 else "client_cert_${slot}.bin"

        internal fun caKeyForSlot(slot: String): String =
            if (slot.isEmpty()) K_CA_ENC else "${K_CA_ENC}_$slot"

        internal fun clientIdKeyForSlot(slot: String): String =
            if (slot.isEmpty()) K_CLIENT_ID else "${K_CLIENT_ID}_$slot"

        internal fun aadFor(base: ByteArray, slot: String): ByteArray =
            if (slot.isEmpty()) base else "${String(base, Charsets.UTF_8)}:$slot".toByteArray(Charsets.UTF_8)

        internal fun upsertProfile(
            current: List<InstanceConfig>,
            profile: InstanceConfig,
        ): List<InstanceConfig> {
            val list = current.toMutableList()
            val index = list.indexOfFirst { it.instanceId == profile.instanceId }
            if (index >= 0) list[index] = profile else list.add(profile)
            return list
        }

    }
}

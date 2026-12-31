package dev.mqttagent.companion.security

import android.content.Context
import android.content.SharedPreferences
import dev.mqttagent.companion.core.CertMetadata
import org.json.JSONObject
import java.io.File
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.util.Base64

internal interface KeyValueEditor {
    fun putString(key: String, value: String)
    fun putLong(key: String, value: Long)
    fun putBoolean(key: String, value: Boolean)
    fun remove(key: String)
}

internal interface KeyValueStore {
    fun getString(key: String): String?
    fun getLong(key: String, default: Long): Long
    fun getBoolean(key: String, default: Boolean): Boolean
    fun edit(block: (KeyValueEditor) -> Unit): Boolean
}

internal interface FileStore {
    fun read(name: String): ByteArray?
    fun writeAtomic(name: String, bytes: ByteArray)
    fun delete(name: String)
}

internal class SharedPrefsStore(context: Context) : KeyValueStore {
    private val prefs: SharedPreferences =
        context.getSharedPreferences("mqttagent_config", Context.MODE_PRIVATE)

    override fun getString(key: String): String? = prefs.getString(key, null)
    override fun getLong(key: String, default: Long): Long = prefs.getLong(key, default)
    override fun getBoolean(key: String, default: Boolean): Boolean = prefs.getBoolean(key, default)

    override fun edit(block: (KeyValueEditor) -> Unit): Boolean {
        val editor = prefs.edit()
        block(object : KeyValueEditor {
            override fun putString(key: String, value: String) { editor.putString(key, value) }
            override fun putLong(key: String, value: Long) { editor.putLong(key, value) }
            override fun putBoolean(key: String, value: Boolean) { editor.putBoolean(key, value) }
            override fun remove(key: String) { editor.remove(key) }
        })
        return editor.commit()
    }
}

internal class AndroidFileStore(root: File) : FileStore {
    private val dir = root.apply { mkdirs() }

    override fun read(name: String): ByteArray? =
        File(dir, name).takeIf { it.isFile }?.readBytes()

    override fun writeAtomic(name: String, bytes: ByteArray) {
        val target = File(dir, name)
        val tmp = File(dir, ".$name.tmp")
        tmp.writeBytes(bytes)
        try {
            Files.move(
                tmp.toPath(), target.toPath(),
                StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE,
            )
        } catch (_: Exception) {
            Files.move(tmp.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING)
        }
    }

    override fun delete(name: String) {
        File(dir, name).delete()
    }
}

/** 证书密文容器内嵌 JSON 编解码与 Base64 工具（供 ConfigStore 复用以精简主文件）。 */
internal object CertJsonCodec {
    fun base64(bytes: ByteArray): String = Base64.getEncoder().encodeToString(bytes)

    fun encodeMetadata(metadata: CertMetadata): String = JSONObject()
        .put("subject", metadata.subject)
        .put("issuer", metadata.issuer)
        .put("not_before", metadata.notBeforeEpochMs)
        .put("not_after", metadata.notAfterEpochMs)
        .put("sha256", metadata.sha256Fingerprint)
        .put("key_algorithm", metadata.keyAlgorithm)
        .toString()

    fun decodeMetadata(raw: String): CertMetadata? = try {
        val obj = JSONObject(raw)
        CertMetadata(
            subject = obj.getString("subject"),
            issuer = obj.getString("issuer"),
            notBeforeEpochMs = obj.getLong("not_before"),
            notAfterEpochMs = obj.getLong("not_after"),
            sha256Fingerprint = obj.getString("sha256"),
            keyAlgorithm = obj.getString("key_algorithm"),
        )
    } catch (_: Throwable) {
        null
    }
}

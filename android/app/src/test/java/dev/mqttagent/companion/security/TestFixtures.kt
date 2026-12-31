package dev.mqttagent.companion.security

import java.io.ByteArrayInputStream
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.security.KeyStore
import java.security.cert.X509Certificate
import java.util.Base64
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey

internal class MemoryKeyValueStore : KeyValueStore {
    private val values = mutableMapOf<String, Any>()

    override fun getString(key: String): String? = values[key] as? String
    override fun getLong(key: String, default: Long): Long = values[key] as? Long ?: default
    override fun getBoolean(key: String, default: Boolean): Boolean =
        values[key] as? Boolean ?: default

    override fun edit(block: (KeyValueEditor) -> Unit): Boolean {
        val pending = mutableMapOf<String, Any?>()
        block(object : KeyValueEditor {
            override fun putString(key: String, value: String) { pending[key] = value }
            override fun putLong(key: String, value: Long) { pending[key] = value }
            override fun putBoolean(key: String, value: Boolean) { pending[key] = value }
            override fun remove(key: String) { pending[key] = null }
        })
        for ((key, value) in pending) {
            if (value == null) values.remove(key) else values[key] = value
        }
        return true
    }
}

internal class MemoryFileStore : FileStore {
    val files = mutableMapOf<String, ByteArray>()

    override fun read(name: String): ByteArray? = files[name]?.copyOf()

    override fun writeAtomic(name: String, bytes: ByteArray) {
        files[name] = bytes.copyOf()
    }

    override fun delete(name: String) {
        files.remove(name)
    }
}

internal class FakeSecretKeyProvider : SecretKeyProvider {
    private val key: SecretKey = KeyGenerator.getInstance("AES")
        .apply { init(256) }
        .generateKey()

    override fun getOrCreateKey(): SecretKey = key
}

internal object Pkcs12Fixture {
    const val PASSWORD = "changeit"
    const val ALIAS = "client"

    fun keytool(): Path {
        val windows = System.getProperty("os.name")?.lowercase()?.contains("win") == true
        val executable = if (windows) "keytool.exe" else "keytool"
        return Paths.get(System.getProperty("java.home"), "bin", executable)
    }

    fun create(): ByteArray {
        val tool = keytool()
        require(Files.isExecutable(tool) || Files.exists(tool)) { "keytool 不可用：$tool" }
        val dir = Files.createTempDirectory("b41-test")
        val file = dir.resolve("client.p12")
        try {
            val process = ProcessBuilder(
                tool.toString(),
                "-genkeypair",
                "-alias", ALIAS,
                "-keyalg", "RSA",
                "-keysize", "2048",
                "-dname", "CN=b41-test-client,O=MqttAgentTest",
                "-validity", "2",
                "-storetype", "PKCS12",
                "-keystore", file.toString(),
                "-storepass", PASSWORD,
                "-keypass", PASSWORD,
            ).redirectErrorStream(true).start()
            val output = process.inputStream.bufferedReader().readText()
            check(process.waitFor() == 0) { "keytool 失败：${output.take(300)}" }
            return Files.readAllBytes(file)
        } finally {
            Files.deleteIfExists(file)
            Files.deleteIfExists(dir)
        }
    }

    fun pemOf(p12: ByteArray): String {
        val store = KeyStore.getInstance("PKCS12")
        ByteArrayInputStream(p12).use { store.load(it, PASSWORD.toCharArray()) }
        val cert = store.getCertificate(ALIAS) as X509Certificate
        val body = Base64.getMimeEncoder(64, "\n".toByteArray())
            .encodeToString(cert.encoded)
        return "-----BEGIN CERTIFICATE-----\n$body\n-----END CERTIFICATE-----\n"
    }
}

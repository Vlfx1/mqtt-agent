package dev.mqttagent.companion.security

import dev.mqttagent.companion.core.CertMetadata
import dev.mqttagent.companion.core.ClientCertMaterial
import java.io.ByteArrayInputStream
import java.security.KeyStore
import java.security.MessageDigest
import java.security.PrivateKey
import java.security.SecureRandom
import java.security.Signature
import java.security.cert.X509Certificate

internal data class RawPkcs12(
    val privateKey: PrivateKey,
    val chain: Array<X509Certificate>,
)

internal interface Pkcs12Inspector {
    fun inspect(bytes: ByteArray, password: CharArray): RawPkcs12
}

internal class JvmPkcs12Inspector : Pkcs12Inspector {
    override fun inspect(bytes: ByteArray, password: CharArray): RawPkcs12 {
        val store = KeyStore.getInstance("PKCS12")
        ByteArrayInputStream(bytes).use { store.load(it, password) }
        val keyAliases = store.aliases().toList().filter { store.isKeyEntry(it) }
        require(keyAliases.size == 1) { "PKCS12 必须恰好包含 1 个私钥条目" }
        val key = store.getKey(keyAliases[0], password)
        require(key is PrivateKey) { "PKCS12 条目不是私钥" }
        require(key.algorithm.equals("RSA", true) || key.algorithm.equals("EC", true)) {
            "仅支持 RSA/EC 私钥"
        }
        val chain = store.getCertificateChain(keyAliases[0])
            ?.mapNotNull { it as? X509Certificate }
            ?.toTypedArray()
            ?: throw IllegalArgumentException("证书链缺失")
        return RawPkcs12(key, chain)
    }
}

/**
 * Validates an imported PKCS12 before anything is persisted (fail-closed).
 * IN-13 第 7 项：按实例隔离证书别名（alias 含 instance_id）与文件槽位。
 */
class Pkcs12Manager internal constructor(
    private val inspector: Pkcs12Inspector = JvmPkcs12Inspector(),
) {
    fun parse(bytes: ByteArray, password: CharArray): Result<ClientCertMaterial> {
        if (bytes.isEmpty()) {
            password.fill('\u0000')
            return Result.failure(IllegalArgumentException("证书文件为空"))
        }
        if (bytes.size > MAX_BYTES) {
            password.fill('\u0000')
            return Result.failure(IllegalArgumentException("证书文件超过 1 MiB"))
        }
        val working = password.copyOf()
        return try {
            validate(inspector.inspect(bytes, working))
        } catch (t: Throwable) {
            Result.failure(IllegalArgumentException("证书解析失败（${t.javaClass.simpleName}）", t))
        } finally {
            working.fill('\u0000')
            password.fill('\u0000')
        }
    }

    /** 按实例校验并解析；别名引用由 [aliasFor] 规范化生成。 */
    fun parseForInstance(instanceId: String, bytes: ByteArray, password: CharArray): Result<ClientCertMaterial> {
        return try {
            ConfigValidation.instanceId(instanceId.ifBlank { "local" }).getOrThrow()
            parse(bytes, password)
        } catch (t: Throwable) {
            password.fill('\u0000')
            Result.failure(t)
        }
    }

    internal fun validate(raw: RawPkcs12): Result<ClientCertMaterial> = runCatching {
        require(raw.chain.isNotEmpty()) { "证书链为空" }
        val chain = orderLeafFirst(raw.chain)
            ?: throw IllegalArgumentException("证书链非 leaf-first 且无法重排")
        require(chain[0].publicKey.algorithm.equals(raw.privateKey.algorithm, true)) {
            "私钥与叶证书算法不一致"
        }
        require(keyMatches(raw.privateKey, chain[0])) { "私钥与叶证书不匹配" }
        ClientCertMaterial(
            privateKey = raw.privateKey,
            certificateChain = chain,
            metadata = metadataOf(chain[0], raw.privateKey),
        )
    }

    companion object {
        const val MAX_BYTES = 1024 * 1024
        const val DEFAULT_ALIAS = "mqttagent-client-local"

        /** 实例隔离的证书 alias：恒含 instance_id，非法 instance_id 直接拒绝（防 alias 注入/串实例）。 */
        fun aliasFor(instanceId: String): String {
            val id = instanceId.ifBlank { "local" }
            require(ConfigValidation.instanceId(id).isSuccess) { "非法 instance_id 不能作为证书别名" }
            return "mqttagent-client-$id"
        }

        /** Re-orders a certificate bag so the leaf is first; null when links are broken. */
        internal fun orderLeafFirst(chain: Array<X509Certificate>): Array<X509Certificate>? {
            if (chain.isEmpty()) return null
            if (chain.size == 1) return chain
            val issuerSubjects = chain.map { it.issuerX500Principal }.toSet()
            val leaves = chain.filter { it.subjectX500Principal !in issuerSubjects }
            if (leaves.size != 1) return null
            val remaining = chain.toMutableList()
            val ordered = mutableListOf(leaves[0])
            remaining.remove(leaves[0])
            while (remaining.isNotEmpty()) {
                val current = ordered.last()
                val next = remaining.firstOrNull {
                    it.subjectX500Principal == current.issuerX500Principal
                } ?: return null
                ordered += next
                remaining.remove(next)
            }
            return ordered.toTypedArray()
        }

        internal fun keyMatches(privateKey: PrivateKey, leaf: X509Certificate): Boolean = try {
            val algorithm = when (privateKey.algorithm.uppercase()) {
                "RSA" -> "SHA256withRSA"
                "EC" -> "SHA256withECDSA"
                else -> return false
            }
            val probe = ByteArray(32).also { SecureRandom().nextBytes(it) }
            val signer = Signature.getInstance(algorithm)
            signer.initSign(privateKey)
            signer.update(probe)
            val signature = signer.sign()
            val verifier = Signature.getInstance(algorithm)
            verifier.initVerify(leaf.publicKey)
            verifier.update(probe)
            verifier.verify(signature)
        } catch (_: Throwable) {
            false
        }

        internal fun metadataOf(leaf: X509Certificate, key: PrivateKey): CertMetadata {
            val digest = MessageDigest.getInstance("SHA-256").digest(leaf.encoded)
            return CertMetadata(
                subject = leaf.subjectX500Principal.name,
                issuer = leaf.issuerX500Principal.name,
                notBeforeEpochMs = leaf.notBefore.time,
                notAfterEpochMs = leaf.notAfter.time,
                sha256Fingerprint = digest.joinToString(":") { "%02X".format(it) },
                keyAlgorithm = key.algorithm,
            )
        }
    }
}

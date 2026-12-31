package dev.mqttagent.companion.security

import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import java.nio.ByteBuffer
import java.security.KeyStore
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

/** Injectable so JVM unit tests can use a plain AES key instead of AndroidKeyStore. */
internal interface SecretKeyProvider {
    fun getOrCreateKey(): SecretKey
}

internal class AndroidKeystoreKeyProvider(
    private val alias: String = DEFAULT_ALIAS,
) : SecretKeyProvider {
    override fun getOrCreateKey(): SecretKey {
        val store = KeyStore.getInstance(PROVIDER).apply { load(null, null) }
        (store.getKey(alias, null) as? SecretKey)?.let { return it }
        val generator = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, PROVIDER)
        val spec = KeyGenParameterSpec.Builder(
            alias,
            KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT,
        )
            .setKeySize(256)
            .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
            .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
            .setUserAuthenticationRequired(false)
            .setRandomizedEncryptionRequired(true)
            .build()
        generator.init(spec)
        return generator.generateKey()
    }

    companion object {
        const val PROVIDER = "AndroidKeyStore"
        const val DEFAULT_ALIAS = "mqttagent.companion.master.v1"
    }
}

/**
 * AES-256-GCM envelope: version(1) | iv(12) | ciphertext+tag(16).
 * AAD binds a blob to its purpose (password, p12 container, custom CA) so a
 * ciphertext cannot be moved between fields without decryption failing.
 *
 * AndroidKeyStore with setRandomizedEncryptionRequired(true) rejects a
 * caller-supplied IV on encrypt; the IV must be read back from Cipher.iv.
 */
class KeystoreCrypto internal constructor(
    private val keys: SecretKeyProvider = AndroidKeystoreKeyProvider(),
) {
    fun encrypt(plaintext: ByteArray, aad: ByteArray): ByteArray {
        val cipher = Cipher.getInstance(TRANSFORMATION)
        cipher.init(Cipher.ENCRYPT_MODE, keys.getOrCreateKey())
        cipher.updateAAD(aad)
        val iv = cipher.iv
        require(iv.size == IV_LEN) { "GCM IV 长度异常" }
        val ciphertext = cipher.doFinal(plaintext)
        return ByteBuffer.allocate(1 + IV_LEN + ciphertext.size)
            .put(VERSION)
            .put(iv)
            .put(ciphertext)
            .array()
    }

    fun decrypt(blob: ByteArray, aad: ByteArray): ByteArray {
        require(blob.size >= 1 + IV_LEN + TAG_BITS / 8) { "密文长度非法" }
        require(blob[0] == VERSION) { "密文版本不支持" }
        val iv = blob.copyOfRange(1, 1 + IV_LEN)
        val cipher = Cipher.getInstance(TRANSFORMATION)
        cipher.init(Cipher.DECRYPT_MODE, keys.getOrCreateKey(), GCMParameterSpec(TAG_BITS, iv))
        cipher.updateAAD(aad)
        return cipher.doFinal(blob, 1 + IV_LEN, blob.size - 1 - IV_LEN)
    }

    fun encryptString(text: String, aad: ByteArray): ByteArray =
        encrypt(text.toByteArray(Charsets.UTF_8), aad)

    fun decryptString(blob: ByteArray, aad: ByteArray): String =
        String(decrypt(blob, aad), Charsets.UTF_8)

    companion object {
        const val VERSION: Byte = 1
        const val IV_LEN = 12
        const val TAG_BITS = 128
        const val TRANSFORMATION = "AES/GCM/NoPadding"
    }
}

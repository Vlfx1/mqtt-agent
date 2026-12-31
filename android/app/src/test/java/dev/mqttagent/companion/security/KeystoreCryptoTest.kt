package dev.mqttagent.companion.security

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

class KeystoreCryptoTest {
    private val crypto = KeystoreCrypto(FakeSecretKeyProvider())
    private val aad = "purpose-a".toByteArray()

    @Test
    fun roundTripAndIvLength() {
        val plain = "s3cret-value".toByteArray()
        val blob = crypto.encrypt(plain, aad)
        assertEquals(KeystoreCrypto.VERSION, blob[0])
        assertEquals(1 + KeystoreCrypto.IV_LEN, blob.size - plain.size - KeystoreCrypto.TAG_BITS / 8)
        assertArrayEquals(plain, crypto.decrypt(blob, aad))
        assertNotEquals(String(plain), String(blob))
    }

    @Test
    fun aadMismatchFails() {
        val blob = crypto.encrypt("value".toByteArray(), aad)
        val failed = runCatching { crypto.decrypt(blob, "purpose-b".toByteArray()) }.isFailure
        assertTrue("AAD 不一致必须解密失败", failed)
    }

    @Test
    fun tamperFails() {
        val blob = crypto.encrypt("value".toByteArray(), aad)
        blob[blob.size - 1] = (blob[blob.size - 1].toInt() xor 0x01).toByte()
        assertTrue(runCatching { crypto.decrypt(blob, aad) }.isFailure)
    }

    @Test
    fun versionAndShortBlobRejected() {
        val blob = crypto.encrypt("value".toByteArray(), aad)
        blob[0] = 9
        assertTrue(runCatching { crypto.decrypt(blob, aad) }.isFailure)
        assertTrue(runCatching { crypto.decrypt(ByteArray(5), aad) }.isFailure)
    }

    @Test
    fun ivIsRandomPerEncryption() {
        val first = crypto.encrypt("same".toByteArray(), aad)
        val second = crypto.encrypt("same".toByteArray(), aad)
        val iv1 = first.copyOfRange(1, 1 + KeystoreCrypto.IV_LEN)
        val iv2 = second.copyOfRange(1, 1 + KeystoreCrypto.IV_LEN)
        assertTrue("12B IV 必须每次随机", !iv1.contentEquals(iv2))
    }

    @Test
    fun encryptPathNeverSuppliesIvToCipher() {
        val source = File(
            "src/main/java/dev/mqttagent/companion/security/KeystoreCrypto.kt",
        ).readText()
        val encryptBody = source.substringAfter("fun encrypt(").substringBefore("fun decrypt(")
        assertTrue("必须回读 cipher.iv", encryptBody.contains("cipher.iv"))
        assertFalse("ENCRYPT_MODE 不得传 GCMParameterSpec", encryptBody.contains("GCMParameterSpec"))
        assertFalse(
            "ENCRYPT_MODE 不得传第三参",
            encryptBody.contains("ENCRYPT_MODE, keys.getOrCreateKey(),"),
        )
    }
}

package dev.mqttagent.companion.security

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test
import java.nio.file.Files

class Pkcs12ManagerTest {
    private val manager = Pkcs12Manager()

    @Test
    fun parsesGeneratedP12AndZeroesPassword() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val p12 = Pkcs12Fixture.create()
        val password = Pkcs12Fixture.PASSWORD.toCharArray()
        val material = manager.parse(p12, password).getOrThrow()
        assertEquals(1, material.certificateChain.size)
        assertEquals("RSA", material.metadata.keyAlgorithm)
        assertTrue(material.metadata.subject.contains("b41-test-client"))
        assertEquals(95, material.metadata.sha256Fingerprint.length)
        assertTrue("口令必须清零", password.all { it == '\u0000' })
    }

    @Test
    fun wrongPasswordFailsClosedAndZeroes() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val p12 = Pkcs12Fixture.create()
        val password = "wrong-password".toCharArray()
        val result = manager.parse(p12, password)
        assertTrue(result.isFailure)
        assertTrue("口令必须清零", password.all { it == '\u0000' })
    }

    @Test
    fun oversizeAndGarbageRejected() {
        val oversize = ByteArray(Pkcs12Manager.MAX_BYTES + 1)
        val password = "x".toCharArray()
        assertTrue(manager.parse(oversize, password).isFailure)
        assertTrue(password.all { it == '\u0000' })

        val garbage = ByteArray(64) { it.toByte() }
        assertTrue(manager.parse(garbage, "x".toCharArray()).isFailure)
    }

    @Test
    fun orderLeafFirstKeepsSingleAndRejectsEmpty() {
        assumeTrue(Files.exists(Pkcs12Fixture.keytool()))
        val p12 = Pkcs12Fixture.create()
        val material = manager.parse(p12, Pkcs12Fixture.PASSWORD.toCharArray()).getOrThrow()
        val ordered = Pkcs12Manager.orderLeafFirst(material.certificateChain)
        assertNotNull(ordered)
        assertTrue(ordered!!.contentEquals(material.certificateChain))
        assertFalse(Pkcs12Manager.orderLeafFirst(emptyArray()) != null)
    }
}

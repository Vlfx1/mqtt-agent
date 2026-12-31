package dev.mqttagent.companion.mqtt

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class DedupeStoreTest {
    private class MemoryPersistence : DedupePersistence {
        var saved: List<String> = emptyList()
        var failSave = false
        override fun load(): List<String> = saved
        override fun save(ids: List<String>): Boolean {
            if (failSave) return false
            saved = ids.toList()
            return true
        }
    }

    @Test
    fun recordsNewIdsOnly() {
        val persistence = MemoryPersistence()
        val store = DedupeStore(persistence, 500)
        assertTrue(store.recordIfNew("a"))
        assertFalse(store.recordIfNew("a"))
        assertFalse(store.recordIfNew(""))
        assertEquals(1, store.size())
        assertTrue(persistence.saved.contains("a"))
    }

    @Test
    fun survivesRestartAndIsBounded() {
        val persistence = MemoryPersistence()
        val first = DedupeStore(persistence, 500)
        repeat(501) { first.recordIfNew("id-$it") }
        assertEquals(500, first.size())

        val restarted = DedupeStore(persistence, 500)
        assertFalse(restarted.recordIfNew("id-500"))
        assertTrue(restarted.recordIfNew("fresh"))
        assertEquals(500, restarted.size())
    }

    @Test
    fun clearRemovesPersistence() {
        val persistence = MemoryPersistence()
        val store = DedupeStore(persistence, 500)
        store.recordIfNew("a")
        store.clear()
        assertEquals(0, store.size())
        assertTrue(persistence.saved.isEmpty())
    }

    @Test
    fun failedSaveRollsBackMemoryAndReturnsFalse() {
        val persistence = MemoryPersistence()
        val store = DedupeStore(persistence, 500)
        store.recordIfNew("old")
        persistence.failSave = true
        assertFalse(store.recordIfNew("new"))
        assertEquals(1, store.size())
        assertFalse(store.contains("new"))
        assertTrue(store.contains("old"))
    }

    @Test
    fun forgetRollsBackRecordedId() {
        val persistence = MemoryPersistence()
        val store = DedupeStore(persistence, 500)
        assertTrue(store.recordIfNew("x"))
        assertTrue(store.forget("x"))
        assertFalse(store.contains("x"))
        assertTrue(persistence.saved.isEmpty())
    }
}
